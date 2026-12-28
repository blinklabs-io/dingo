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

package blockfrost

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/offchainmetadata"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gscript "github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/btcsuite/btcd/btcutil/bech32"
)

var (
	ErrInvalidAddress  = errors.New("invalid address")
	ErrAddressNotFound = errors.New("address not found")
	ErrInvalidBlockID  = errors.New("invalid block id")
	ErrBlockNotFound   = errors.New("block not found")
	// ErrTipBlockUnavailable reports that the block the ledger or IndexerDB
	// tip names is not stored: either it stayed absent across several rereads
	// of the tip, or a listing found the IndexerDB tip missing from the block
	// store.
	ErrTipBlockUnavailable = errors.New("chain tip block unavailable")
	ErrEpochNotFound       = errors.New("epoch not found")
	// ErrHistoryNotRetained reports a historical query whose source rows
	// this node no longer holds, as opposed to a query whose answer is
	// genuinely empty.
	ErrHistoryNotRetained = errors.New("history not retained")
	ErrAssetNotFound      = errors.New("asset not found")
	ErrDRepNotFound       = errors.New("drep not found")
	ErrInvalidTransaction = errors.New("invalid transaction")
	// ErrTransactionRejected reports a well-formed transaction the mempool
	// declined, e.g. failing script validation or an unresolvable input. It
	// is distinct from ErrInvalidTransaction so submission does not report a
	// decodable transaction as malformed CBOR.
	ErrTransactionRejected = errors.New("transaction rejected")
	// ErrTransactionEvaluation reports a transaction that decoded cleanly but
	// could not be evaluated, e.g. an input the ledger cannot resolve or a
	// script that fails. It is deliberately distinct from
	// ErrInvalidTransaction so the evaluation endpoints do not report a
	// well-formed transaction as malformed CBOR.
	ErrTransactionEvaluation = errors.New("transaction evaluation failed")
	// ErrAdditionalUtxoUnresolved reports a supplied UTxO that names an input
	// without describing its output, and that the ledger does not hold
	// either, so there is nothing to evaluate against.
	ErrAdditionalUtxoUnresolved = errors.New(
		"additionalUtxoSet entry has no usable output and is not on chain",
	)
	// ErrLedgerUnavailable reports a submission or evaluation that failed
	// because the node's own storage could not answer, not because the
	// transaction was at fault. It is the ledger-side counterpart of
	// ErrMempoolUnavailable: both name a node condition the caller can
	// retry rather than a transaction it must fix.
	ErrLedgerUnavailable = errors.New("ledger state unavailable")
	// ErrEvaluationOverloaded reports an evaluation refused because the node
	// is already evaluating as many transactions as it admits.
	ErrEvaluationOverloaded = errors.New("transaction evaluation overloaded")
	ErrInvalidPoolID        = errors.New("invalid pool id")
	ErrMempoolUnavailable   = errors.New("mempool unavailable")
	ErrMempoolFull          = errors.New("mempool full")
	ErrTransactionNotFound  = errors.New("transaction not found")
	ErrInvalidStakeAddress  = errors.New("invalid stake address")
	// ErrProtocolParamsUnavailable reports that no protocol parameters exist
	// for the requested point. Byron carries no protocol-parameter CBOR, so a
	// genuine Byron prefix reaches this during a from-genesis sync; it is an
	// expected state rather than a node fault, and callers must not
	// substitute Shelley-shaped defaults for it.
	ErrProtocolParamsUnavailable = errors.New(
		"protocol parameters not available",
	)
	// ErrMetadataLabelNotFound reports a metadata label no transaction
	// carries.
	ErrMetadataLabelNotFound = errors.New("metadata label not found")
)

// drepInactivityFromPParams reads the Conway-era drep_activity parameter from
// pparams. The second return reports whether the era defines the parameter at
// all, which a bare uint64 cannot express: a chain that genuinely configured
// drep_activity to 0 and an era with no DRep semantics are different facts.
func drepInactivityFromPParams(
	pparams lcommon.ProtocolParameters,
) (uint64, bool) {
	// Dijkstra embeds ConwayProtocolParameters, but a type switch matches
	// concrete types, so *Dijkstra never falls into the *Conway case and each
	// era needs its own arm.
	switch pp := pparams.(type) {
	case *dijkstra.DijkstraProtocolParameters:
		return pp.DRepInactivityPeriod, true
	case *conway.ConwayProtocolParameters:
		return pp.DRepInactivityPeriod, true
	default:
		// Byron has no protocol parameters at all, and every era before
		// Conway has parameters but no DRep semantics. Neither can report a
		// drep_activity value, and neither may borrow one.
		return 0, false
	}
}

// TransactionSubmitter accepts raw transaction CBOR for mempool admission.
type TransactionSubmitter interface {
	AddTransaction(ctx context.Context, txType uint, txBytes []byte) error
}

// transactionEvaluator evaluates a decoded transaction's scripts against the
// ledger. It mirrors TransactionSubmitter on the submission path: the
// evaluation endpoints depend only on this call, so how an evaluation failure
// is classified can be exercised without a live ledger.
type transactionEvaluator interface {
	EvaluateTxWithUtxosContext(
		ctx context.Context,
		tx lcommon.Transaction,
		additional []lcommon.Utxo,
	) (
		uint64,
		lcommon.ExUnits,
		map[lcommon.RedeemerKey]lcommon.ExUnits,
		error,
	)
}

// liveUtxoReader reads a UTxO from the ledger's live UTxO set.
type liveUtxoReader interface {
	UtxoByRef(txID []byte, index uint32) (*models.Utxo, error)
}

// NodeAdapter wraps a real dingo Node's LedgerState to
// implement the BlockfrostNode interface.
type NodeAdapter struct {
	ledgerState *ledger.LedgerState
	// paramsCache holds the prepared current protocol parameters for one
	// ledger consensus context.
	paramsCache atomic.Pointer[currentParamsEntry]
	// paramsMu serializes conversion on a cache miss, so concurrent first
	// requests for a new generation share one entry and one encoded body.
	paramsMu sync.Mutex
	// indexer is the IndexerDB the API rows are read from.
	indexer   *indexerdb.Store
	submitter TransactionSubmitter
	evaluator transactionEvaluator
	// liveUtxos resolves supplied evaluation UTxOs against the ledger. It is
	// nil in tests that evaluate without a ledger, where nothing is on chain.
	liveUtxos liveUtxoReader
	// mempool serves the mempool read endpoints. It is nil when the
	// submitter does not expose the pool, which those endpoints report as
	// ErrMempoolUnavailable.
	mempool mempoolReader
	// mempoolAddresses is nil when the submitter does not expose the pool's
	// address index, which the address endpoint reports as
	// ErrMempoolUnavailable.
	mempoolAddresses mempoolAddressReader
	// afterUTXOPage, when set, runs once a UTxO listing page has been read
	// and before its rows are enriched; tests use it to commit a rollback in
	// that window.
	afterUTXOPage func()
	// summaryLimits overrides the address summary read budget. The zero
	// value selects the defaults.
	summaryLimits addressSummaryLimits
	// activePools caches the ordered active pool list per tip point.
	activePools activePoolCache
	// liveStakeTotal caches the network-wide live stake per tip point.
	liveStakeTotal tipCache[uint64]
	// calidusKeys caches each pool's selected Calidus key registration per
	// tip point.
	calidusKeys tipCache[map[string]calidusRegistration]
	// immutablePoint, when set, replaces the ledger's immutable point; tests
	// use it to fix the settled slot.
	immutablePoint func(context.Context) (ocommon.Point, bool, error)
	// assetList holds the asset count and listed quantities at a slot no
	// rollback can reach.
	assetList assetListBase
	// epochActivity caches the block and transaction totals of epochs no
	// rollback can reach.
	epochActivity epochActivityCache
	// epochStakeSlices caches the slice starts of settled stake snapshots.
	epochStakeSlices epochStakeSliceCache
}

// ErrAddressSummaryTooLarge reports an address summary whose read work
// exceeded the per-request budget.
var ErrAddressSummaryTooLarge = errors.New(
	"address summary exceeds read budget",
)

// NewNodeAdapter creates a NodeAdapter that reads API rows from indexer and
// live ledger state from ls.
func NewNodeAdapter(
	ls *ledger.LedgerState,
	submitter TransactionSubmitter,
	indexer *indexerdb.Store,
) (*NodeAdapter, error) {
	if ls == nil {
		return nil, errors.New(
			"new node adapter: ledger state must not be nil",
		)
	}
	if indexer == nil {
		return nil, errors.New(
			"new node adapter: IndexerDB store must not be nil",
		)
	}
	reader, _ := submitter.(mempoolReader)
	addresses, _ := submitter.(mempoolAddressReader)
	return &NodeAdapter{
		ledgerState:      ls,
		indexer:          indexer,
		submitter:        submitter,
		evaluator:        ls,
		liveUtxos:        ls,
		mempool:          reader,
		mempoolAddresses: addresses,
	}, nil
}

// dataTip is the chain position the served rows cover: the IndexerDB's tip,
// so no history route answers beyond what the IndexerDB holds.
func (a *NodeAdapter) dataTip() (ochainsync.Tip, error) {
	return a.dataTipAt(nil)
}

func (a *NodeAdapter) dataTipAt(txn *database.Txn) (ochainsync.Tip, error) {
	tip, err := a.indexer.Tip(txn)
	if err != nil {
		return ochainsync.Tip{}, fmt.Errorf("read indexer tip: %w", err)
	}
	return ochainsync.Tip{
		Point:       ocommon.NewPoint(tip.Slot, tip.Hash),
		BlockNumber: tip.BlockNumber,
	}, nil
}

// rewardStakeInputsIncomplete reports whether a snapshot in [from, through)
// still has stake inputs being written, as the IndexerDB records it in its own
// sync state.
func (a *NodeAdapter) rewardStakeInputsIncomplete(
	txn *database.Txn,
	from uint64,
	through uint64,
) (bool, error) {
	raw, err := a.db().GetSyncState(models.RewardStakeInputsPendingKey, txn)
	if err != nil {
		return false, err
	}
	entries, err := epochengine.ParseRewardStakeInputsPending(raw)
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		if e.Epoch >= from && e.Epoch < through {
			return true, nil
		}
	}
	return false, nil
}

// db is the database API rows are read from.
func (a *NodeAdapter) db() *database.Database {
	return a.indexer.Database()
}

func uintToUint8(v uint, fieldName string) (uint8, error) {
	if v > math.MaxUint8 {
		return 0, fmt.Errorf(
			"%s out of range for uint8: %d",
			fieldName,
			v,
		)
	}
	return uint8(v), nil
}

func uint64ToInt64(v uint64, fieldName string) (int64, error) {
	if v > math.MaxInt64 {
		return 0, fmt.Errorf(
			"%s out of range for int64: %d",
			fieldName,
			v,
		)
	}
	return int64(v), nil
}

func uint64ToInt32(v uint64, fieldName string) (int32, error) {
	if v > math.MaxInt32 {
		return 0, fmt.Errorf(
			"%s out of range for int32: %d",
			fieldName,
			v,
		)
	}
	return int32(v), nil
}

func delegationActivationEpoch(
	ls *ledger.LedgerState,
	slot uint64,
) (int32, error) {
	epoch, err := ls.SlotToEpoch(slot)
	if err != nil {
		return 0, err
	}
	// Stake delegation becomes active after snapshot
	// rotation, two epochs after the certificate epoch.
	return uint64ToInt32(
		epoch.EpochId+2,
		"delegation active epoch",
	)
}

// accountHistoryBlockInfo resolves the tx_slot, block_time (Unix seconds), and
// block_height fields shared by the account delegation and registration
// history endpoints. The block height comes from the block store (keyed by
// block hash, since the metadata SQL schema does not hold block numbers);
// blockNumbers caches lookups across the rows of a single response.
func (a *NodeAdapter) accountHistoryBlockInfo(
	ctx context.Context,
	txSlot uint64,
	blockHash []byte,
	blockNumbers map[string]uint64,
) (slot, blockTime, height int64, err error) {
	slot, err = uint64ToInt64(txSlot, "account history tx slot")
	if err != nil {
		return 0, 0, 0, err
	}

	blockHashKey := hex.EncodeToString(blockHash)
	blockHeight, ok := blockNumbers[blockHashKey]
	if !ok {
		block, err := a.ledgerState.BlockByHash(ctx, blockHash)
		if err != nil {
			return 0, 0, 0, fmt.Errorf(
				"get block %x for account history: %w",
				blockHash,
				err,
			)
		}
		blockHeight = block.Number
		blockNumbers[blockHashKey] = blockHeight
	}
	height, err = uint64ToInt64(blockHeight, "account history block height")
	if err != nil {
		return 0, 0, 0, err
	}

	slotTime, err := a.ledgerState.SlotToTime(txSlot)
	if err != nil {
		return 0, 0, 0, fmt.Errorf(
			"get block time for slot %d: %w",
			txSlot,
			err,
		)
	}
	return slot, slotTime.Unix(), height, nil
}

// ChainTip returns the current chain tip from the ledger
// state.
func (a *NodeAdapter) ChainTip() (
	ChainTipInfo, error,
) {
	tip := a.ledgerState.Tip()
	return ChainTipInfo{
		BlockHash: hex.EncodeToString(
			tip.Point.Hash,
		),
		Slot:        tip.Point.Slot,
		BlockNumber: tip.BlockNumber,
	}, nil
}

func (a *NodeAdapter) LatestBlock(ctx context.Context) (
	BlockInfo, error,
) {
	block, err := a.tipBlock(ctx)
	if err != nil {
		return BlockInfo{}, err
	}
	return a.blockInfoFromBlock(ctx, block)
}

// BlockByHashOrNumber returns block information by hash or height.
func (a *NodeAdapter) BlockByHashOrNumber(
	ctx context.Context,
	id string,
) (BlockInfo, error) {
	if a.isGenesisHash(id) {
		return a.genesisBlockByHash(ctx, id)
	}
	block, err := a.resolveBlock(ctx, id)
	if err != nil {
		return BlockInfo{}, err
	}
	return a.blockInfoFromBlock(ctx, block)
}

// resolveBlock loads the block named by a 64-character hex hash or a decimal
// height. Errors wrap ErrInvalidBlockID for a malformed identifier and
// ErrBlockNotFound for one that names no stored block.
func (a *NodeAdapter) resolveBlock(
	ctx context.Context,
	id string,
) (models.Block, error) {
	if len(id) == 64 {
		hash, err := hex.DecodeString(id)
		if err != nil {
			return models.Block{}, fmt.Errorf(
				"decode block hash %q: %w",
				id,
				ErrInvalidBlockID,
			)
		}
		if hasUpperCaseHex(id) {
			return models.Block{}, fmt.Errorf(
				"block %s: %w: %w",
				id,
				ErrBlockNotFound,
				errUpperCaseHex,
			)
		}
		block, err := a.ledgerState.BlockByHash(ctx, hash)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				return models.Block{}, fmt.Errorf(
					"block %s: %w",
					id,
					ErrBlockNotFound,
				)
			}
			return models.Block{}, err
		}
		return a.withinDataTip(id, block)
	}

	height, ok := parseBlockfrostUint(id)
	if !ok {
		return models.Block{}, fmt.Errorf(
			"parse block height %q: %w",
			id,
			ErrInvalidBlockID,
		)
	}
	block, err := database.BlockByNumber(ctx, a.db(), height)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return models.Block{}, fmt.Errorf(
				"block %s: %w",
				id,
				ErrBlockNotFound,
			)
		}
		return models.Block{}, err
	}
	return a.withinDataTip(id, block)
}

// withinDataTip hides a block above the data tip: the block store holds
// blocks the IndexerDB has not indexed, whose transactions would read as
// missing.
func (a *NodeAdapter) withinDataTip(
	id string,
	block models.Block,
) (models.Block, error) {
	tip, err := a.dataTip()
	if err != nil {
		return models.Block{}, err
	}
	if block.Slot > tip.Point.Slot {
		return models.Block{}, fmt.Errorf(
			"block %s: %w",
			id,
			ErrBlockNotFound,
		)
	}
	return block, nil
}

func (a *NodeAdapter) blockInfoFromBlock(
	ctx context.Context,
	block models.Block,
) (BlockInfo, error) {
	return a.blockInfoWithDelegates(ctx, block, nil)
}

// blockInfoWithDelegates builds a block's info, naming its slot leader from
// delegates, the genesis delegate keys by slot, when it holds the block's
// slot.
func (a *NodeAdapter) blockInfoWithDelegates(
	ctx context.Context,
	block models.Block,
	delegates map[uint64][]lcommon.Blake2b224,
) (BlockInfo, error) {
	decodedBlock, err := block.Decode()
	if err != nil {
		return BlockInfo{}, fmt.Errorf(
			"decode block %x: %w",
			block.Hash,
			err,
		)
	}
	transactionCount, err := a.ledgerState.BlockTransactionCount(ctx, block)
	if err != nil {
		return BlockInfo{}, fmt.Errorf("get transactions for block %x: %w", block.Hash, err)
	}
	epoch, err := a.ledgerState.SlotToEpoch(block.Slot)
	if err != nil {
		return BlockInfo{}, fmt.Errorf(
			"get epoch for block slot %d: %w",
			block.Slot,
			err,
		)
	}
	slotTime, err := a.ledgerState.SlotToTime(block.Slot)
	if err != nil {
		return BlockInfo{}, fmt.Errorf(
			"get time for block slot %d: %w",
			block.Slot,
			err,
		)
	}
	tip, err := a.dataTip()
	if err != nil {
		return BlockInfo{}, err
	}
	confirmations := uint64(0)
	if tip.BlockNumber >= block.Number {
		confirmations = tip.BlockNumber - block.Number
	}

	output, fees, err := a.blockOutputAndFees(ctx, block.Hash)
	if err != nil {
		return BlockInfo{}, fmt.Errorf(
			"aggregate output and fees for block %x: %w",
			block.Hash,
			err,
		)
	}

	blockVRF, opCert, opCertCounter := praosHeaderFields(
		decodedBlock.Header(),
	)

	nextBlock, err := a.nextBlockHash(ctx, block.ID, tip.Point)
	if err != nil {
		return BlockInfo{}, fmt.Errorf(
			"resolve next block for block %x: %w",
			block.Hash,
			err,
		)
	}

	slotLeader, err := a.blockSlotLeader(block, decodedBlock, delegates)
	if err != nil {
		return BlockInfo{}, err
	}
	return BlockInfo{
		Hash:            hex.EncodeToString(block.Hash),
		Slot:            block.Slot,
		Height:          block.Number,
		Epoch:           epoch.EpochId,
		EpochSlot:       block.Slot - epoch.StartSlot,
		Time:            slotTime.Unix(),
		Size:            blockSize(block, decodedBlock),
		TxCount:         transactionCount,
		SlotLeader:      slotLeader,
		IsEpochBoundary: block.Type == gledger.BlockTypeByronEbb,
		PreviousBlock:   a.previousBlockHash(block.PrevHash),
		Confirmations:   confirmations,
		Output:          output,
		Fees:            fees,
		BlockVRF:        blockVRF,
		OPCert:          opCert,
		OPCertCounter:   opCertCounter,
		NextBlock:       nextBlock,
	}, nil
}

// previousBlockHash returns the previous_block of a block whose header names
// prevHash. The chain's first block names no predecessor, but db-sync records
// the genesis distribution as a pseudo-block keyed by the Byron genesis hash
// and links the first block to it, so that hash stands in.
func (a *NodeAdapter) previousBlockHash(prevHash []byte) string {
	if hash := blockHashString(prevHash); hash != "" {
		return hash
	}
	return a.byronGenesisHash()
}

// byronGenesisHash returns the configured Byron genesis hash, or "" when no
// Byron genesis is loaded.
func (a *NodeAdapter) byronGenesisHash() string {
	cfg := a.ledgerState.CardanoNodeConfig()
	if cfg == nil || cfg.ByronGenesis() == nil {
		return ""
	}
	return cfg.ByronGenesisHash
}

// blockOutputAndFees aggregates the total lovelace output and fees across all
// transactions in a block. Fees are summed from each transaction's recorded
// fee. For phase-2 invalid transactions, the collateral return (rather than the
// discarded outputs) counts toward the block output, matching the
// per-transaction endpoint.
func (a *NodeAdapter) blockOutputAndFees(
	ctx context.Context,
	blockHash []byte,
) (output string, fees string, err error) {
	totals, err := a.db().GetBlockTransactionTotals(ctx, blockHash, nil)
	if err != nil {
		return "", "", fmt.Errorf(
			"get block transaction totals for block %x: %w",
			blockHash,
			err,
		)
	}
	return totals.Output, totals.Fees, nil
}

// nextBlockHash returns the hash of the next indexed block after the block with
// the given internal ID, skipping gaps in the ID space, or nil when the block
// is the chain tip (no successor).
func (a *NodeAdapter) nextBlockHash(
	ctx context.Context,
	id uint64,
	tipPoint ocommon.Point,
) (*string, error) {
	if len(tipPoint.Hash) == 0 || id == math.MaxUint64 {
		return nil, nil
	}
	txn := a.db().Transaction(ctx, false)
	defer txn.Rollback() //nolint:errcheck
	tipID, err := tipBlockID(txn, tipPoint)
	if err != nil {
		return nil, err
	}
	if id >= tipID {
		return nil, nil
	}
	nextID, next, err := a.db().BlockPointAtOrAfterIndex(
		id+1,
		txn,
	)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if nextID > tipID {
		return nil, nil
	}
	hash := hex.EncodeToString(next.Hash)
	return &hash, nil
}

// blockSize returns the Blockfrost block size. cardano-db-sync stores the
// header's block_body_size for Shelley-based blocks (pHeaderBlockSize) and
// the length of the whole encoded block for Byron, whose headers carry no
// body size (Byron.blockLength and boundaryBlockLength).
func blockSize(block models.Block, decoded gledger.Block) uint64 {
	switch block.Type {
	case gledger.BlockTypeByronEbb, gledger.BlockTypeByronMain:
		return uint64(len(block.Cbor))
	default:
		return decoded.Header().BlockBodySize()
	}
}

// praosHeaderFields extracts the Blockfrost block_vrf, op_cert, and
// op_cert_counter values from a Praos/TPraos block header. Byron and unknown
// headers carry none of these, so all three returns are nil.
func praosHeaderFields(
	header gledger.BlockHeader,
) (blockVRF *string, opCert *string, opCertCounter *string) {
	var vrfKey, opCertHotVkey []byte
	var counter uint64
	switch h := header.(type) {
	case *shelley.ShelleyBlockHeader:
		vrfKey = h.Body.VrfKey
		opCertHotVkey = h.Body.OpCertHotVkey
		counter = uint64(h.Body.OpCertSequenceNumber)
	case *allegra.AllegraBlockHeader:
		vrfKey = h.Body.VrfKey
		opCertHotVkey = h.Body.OpCertHotVkey
		counter = uint64(h.Body.OpCertSequenceNumber)
	case *mary.MaryBlockHeader:
		vrfKey = h.Body.VrfKey
		opCertHotVkey = h.Body.OpCertHotVkey
		counter = uint64(h.Body.OpCertSequenceNumber)
	case *alonzo.AlonzoBlockHeader:
		vrfKey = h.Body.VrfKey
		opCertHotVkey = h.Body.OpCertHotVkey
		counter = uint64(h.Body.OpCertSequenceNumber)
	case *babbage.BabbageBlockHeader:
		vrfKey = h.Body.VrfKey
		opCertHotVkey = h.Body.OpCert.HotVkey
		counter = uint64(h.Body.OpCert.SequenceNumber)
	case *conway.ConwayBlockHeader:
		vrfKey = h.Body.VrfKey
		opCertHotVkey = h.Body.OpCert.HotVkey
		counter = uint64(h.Body.OpCert.SequenceNumber)
	case *dijkstra.DijkstraBlockHeader:
		vrfKey = h.Body.VrfKey
		opCertHotVkey = h.Body.OpCert.HotVkey
		counter = uint64(h.Body.OpCert.SequenceNumber)
	default:
		// Byron and unknown headers have no Praos/TPraos header fields.
		return nil, nil, nil
	}
	if len(vrfKey) > 0 {
		if encoded, err := bech32EncodeData("vrf_vk", vrfKey); err == nil {
			blockVRF = &encoded
		}
	}
	if len(opCertHotVkey) > 0 {
		hexCert := hex.EncodeToString(opCertHotVkey)
		opCert = &hexCert
	}
	counterStr := strconv.FormatUint(counter, 10)
	opCertCounter = &counterStr
	return blockVRF, opCert, opCertCounter
}

// bech32EncodeData bech32-encodes raw 8-bit data under the given human-readable
// prefix, converting to the 5-bit groups bech32 requires.
func bech32EncodeData(hrp string, data []byte) (string, error) {
	conv, err := bech32.ConvertBits(data, 8, 5, true)
	if err != nil {
		return "", fmt.Errorf("convert bits: %w", err)
	}
	encoded, err := bech32.Encode(hrp, conv)
	if err != nil {
		return "", fmt.Errorf("bech32 encode: %w", err)
	}
	return encoded, nil
}

// LatestBlockTxHashes returns transaction hashes from the
// latest block.
func (a *NodeAdapter) LatestBlockTxHashes(ctx context.Context) (
	[]string, error,
) {
	block, err := a.tipBlock(ctx)
	if err != nil {
		return nil, fmt.Errorf("get latest block: %w", err)
	}
	txs, err := a.ledgerState.BlockTransactions(ctx, block)
	if err != nil {
		return nil, fmt.Errorf("get transactions for latest block: %w", err)
	}
	ret := make([]string, 0, len(txs))
	for _, tx := range txs {
		ret = append(ret, tx.Hash().String())
	}
	return ret, nil
}

// CurrentEpoch returns information about the current
// epoch.
func (a *NodeAdapter) CurrentEpoch(
	ctx context.Context,
) (EpochInfo, error) {
	tip, err := a.dataTip()
	if err != nil {
		return EpochInfo{}, err
	}
	tipEpoch, err := a.ledgerState.SlotToEpoch(tip.Point.Slot)
	if err != nil {
		return EpochInfo{}, fmt.Errorf(
			"get epoch for tip slot %d: %w",
			tip.Point.Slot,
			err,
		)
	}
	// The latest epoch keeps answering while a bootstrap's backfill is still
	// filling in the blocks below the anchor.
	return a.epochInfoFor(ctx, tipEpoch, tip.Point.Slot, false)
}

// CurrentProtocolParams returns the current protocol
// parameters, with any synthetic (not-yet-real) PlutusV2 cost model
// omitted -- see LedgerState.GetCurrentPParamsForReporting. This is a
// reporting surface (GET /epochs/latest/parameters, and other callers'
// non-cost-model numeric reads), not an internal validation/fee-computation
// path, so the filtered view is correct here.
func (a *NodeAdapter) CurrentProtocolParams() (
	ProtocolParamsInfo, error,
) {
	entry, err := a.currentParams()
	if err != nil {
		return ProtocolParamsInfo{}, err
	}
	return entry.info, nil
}

// currentParamsEntry is the current protocol parameters converted for
// reporting, with the JSON body of GET /epochs/latest/parameters built the
// first time it is asked for. Entries are immutable once published: readers
// share the cost-model maps and the body.
type currentParamsEntry struct {
	generation uint64
	info       ProtocolParamsInfo
	bodyOnce   sync.Once
	body       []byte
	bodyErr    error
}

// currentParams returns the entry for the ledger's current consensus context,
// converting the parameters only when that context has changed since the last
// call. The generation is read before the parameters, so a publication in
// between stores newer parameters under the older generation; the next call
// then sees the newer generation and converts again.
func (a *NodeAdapter) currentParams() (*currentParamsEntry, error) {
	generation := a.ledgerState.ConsensusContextGeneration()
	if cached := a.cachedParams(generation); cached != nil {
		return cached, nil
	}
	a.paramsMu.Lock()
	defer a.paramsMu.Unlock()
	if cached := a.cachedParams(generation); cached != nil {
		return cached, nil
	}
	// The IndexerDB's epoch row can lag the ledger across a rollover, so the
	// epoch, its nonce and its parameters all come from one ledger snapshot.
	epoch, nonce, pparams := a.ledgerState.
		CurrentEpochNonceAndPParamsForReporting()
	if pparams == nil {
		// A Byron prefix has no protocol-parameter CBOR to report. Surface
		// the sentinel so the handler can answer "not found" rather than
		// reporting a node fault for an expected stage of a genesis sync.
		return nil, ErrProtocolParamsUnavailable
	}
	info, err := protocolParamsInfoFromNative(pparams, epoch)
	if err != nil {
		return nil, fmt.Errorf(
			"convert current protocol parameters: %w",
			err,
		)
	}
	info.Nonce = hex.EncodeToString(nonce)
	entry := &currentParamsEntry{generation: generation, info: info}
	if generation != 0 {
		a.paramsCache.Store(entry)
	}
	return entry, nil
}

func (a *NodeAdapter) cachedParams(generation uint64) *currentParamsEntry {
	cached := a.paramsCache.Load()
	if generation == 0 || cached == nil || cached.generation != generation {
		return nil
	}
	return cached
}

// LatestProtocolParamsJSON returns the response body of
// GET /epochs/latest/parameters, encoded once per consensus context.
func (a *NodeAdapter) LatestProtocolParamsJSON() ([]byte, error) {
	entry, err := a.currentParams()
	if err != nil {
		return nil, err
	}
	entry.bodyOnce.Do(func() {
		var buf bytes.Buffer
		entry.bodyErr = json.NewEncoder(&buf).Encode(
			protocolParamsResponse(entry.info),
		)
		entry.body = buf.Bytes()
	})
	return entry.body, entry.bodyErr
}

// EpochProtocolParams returns protocol parameters for the
// requested epoch.
func (a *NodeAdapter) EpochProtocolParams(
	ctx context.Context,
	epoch uint64,
) (ProtocolParamsInfo, error) {
	// Resolve the era active at the requested epoch via the epoch
	// table — the metadata-store GetPParams now requires an era so
	// the row's era_id matches the chosen decoder. Without this
	// lookup, picking an era from the row's own era_id would not
	// disambiguate the rollover-boundary case where two rows exist
	// at the same epoch with different shapes.
	//
	// Both reads run under one read transaction so a rollback or
	// epoch-rollover commit landing between them can't surface a
	// row whose era_id disagrees with the era chosen by GetEpoch.
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	epochRow, err := db.GetEpoch(epoch, txn)
	if err != nil {
		return ProtocolParamsInfo{}, fmt.Errorf(
			"get epoch %d: %w", epoch, err,
		)
	}
	if epochRow == nil {
		return ProtocolParamsInfo{}, fmt.Errorf(
			"get protocol parameters for epoch %d: %w",
			epoch,
			ErrEpochNotFound,
		)
	}
	era := eras.GetEraById(epochRow.EraId)
	if era == nil {
		return ProtocolParamsInfo{}, fmt.Errorf(
			"get protocol parameters for epoch %d: unknown era ID %d",
			epoch,
			epochRow.EraId,
		)
	}
	pparamRows, err := db.GetPParamRows(epoch, era.Id, txn)
	if err != nil {
		return ProtocolParamsInfo{}, fmt.Errorf(
			"get protocol parameters for epoch %d: %w",
			epoch,
			err,
		)
	}
	if len(pparamRows) == 0 {
		// The epoch row resolved above, so the epoch itself exists; only
		// its parameters do not. Byron is the era where that is the norm
		// rather than a gap, and it stays reachable long after a sync
		// completes via GET /epochs/0/parameters. Reporting "epoch not
		// found" would tell the caller something false about what the node
		// holds.
		return ProtocolParamsInfo{}, fmt.Errorf(
			"get protocol parameters for epoch %d: %w",
			epoch,
			ErrProtocolParamsUnavailable,
		)
	}
	if era.DecodePParamsFunc == nil {
		// ByronEraDesc defines no decoder because the era has no parameter
		// CBOR to decode. Unreachable while the empty-rows check above
		// runs first, but the nil call would panic if that ever reordered.
		return ProtocolParamsInfo{}, fmt.Errorf(
			"get protocol parameters for epoch %d: era %d: %w",
			epoch,
			era.Id,
			ErrProtocolParamsUnavailable,
		)
	}
	pparamRow := pparamRows[0]
	pparams, err := era.DecodePParamsFunc(
		pparamRow.Cbor,
	)
	if err != nil {
		return ProtocolParamsInfo{}, fmt.Errorf(
			"decode protocol parameters for epoch %d from row epoch %d: %w",
			epoch,
			pparamRow.Epoch,
			err,
		)
	}
	if pparams == nil {
		return ProtocolParamsInfo{}, fmt.Errorf(
			"get protocol parameters for epoch %d: %w",
			epoch,
			ErrEpochNotFound,
		)
	}
	if a.ledgerState != nil {
		pparams, err = a.ledgerState.EpochPParamsForReporting(
			ctx, db, txn, epoch, pparams,
		)
		if err != nil {
			return ProtocolParamsInfo{}, fmt.Errorf(
				"get protocol parameters for epoch %d: %w",
				epoch,
				err,
			)
		}
	}
	info, err := protocolParamsInfoFromNative(
		pparams,
		epoch,
	)
	if err != nil {
		return ProtocolParamsInfo{}, fmt.Errorf(
			"convert protocol parameters for epoch %d: %w",
			epoch,
			err,
		)
	}
	info.Nonce = hex.EncodeToString(epochRow.Nonce)
	return info, nil
}

// circulatingSupply is Blockfrost's circulating supply, the live UTxOs plus
// the unwithdrawn rewards, script-locked outputs included. Summing the UTxO
// set per request would scan all of it, so it is the rest of total: every
// lovelace outside the reserves is in the treasury, a UTxO, a reward balance,
// a deposit, the fee pots (see feePots) or the current epoch's pending
// donations.
func (a *NodeAdapter) circulatingSupply(
	txn *database.Txn,
	total uint64,
	treasury uint64,
) (uint64, error) {
	meta := a.db().Metadata()
	held := treasury
	add := func(name string, amount uint64) error {
		if amount > math.MaxUint64-held {
			return fmt.Errorf("%s overflows the held supply", name)
		}
		held += amount
		return nil
	}

	accountDeposits, unknownDeposits, err := meta.GetActiveAccountDepositTotal(
		txn.Metadata(),
	)
	if err != nil {
		return 0, fmt.Errorf("get account deposits: %w", err)
	}
	if unknownDeposits > 0 {
		// An import baseline written before deposits were preserved records
		// none; the figure then includes those deposits.
		slog.Warn(
			"circulating supply includes account deposits that are not recorded",
			"component", "blockfrost",
			"accounts", unknownDeposits,
		)
	}
	if err := add("account deposits", accountDeposits); err != nil {
		return 0, err
	}
	poolHashes, err := meta.GetActivePoolKeyHashes(txn.Metadata())
	if err != nil {
		return 0, fmt.Errorf("get active pools: %w", err)
	}
	pools := make([]lcommon.PoolKeyHash, len(poolHashes))
	for i, hash := range poolHashes {
		pools[i] = lcommon.NewBlake2b224(hash)
	}
	poolDeposits, err := meta.GetPoolDepositsHeld(pools, txn.Metadata())
	if err != nil {
		return 0, fmt.Errorf("get pool deposits: %w", err)
	}
	for _, deposit := range poolDeposits {
		if err := add("pool deposits", deposit); err != nil {
			return 0, err
		}
	}
	drepDeposits, err := meta.GetDrepLastRegistrationDeposits(txn.Metadata())
	if err != nil {
		return 0, fmt.Errorf("get DRep deposits: %w", err)
	}
	for _, deposit := range drepDeposits {
		if err := add("DRep deposits", deposit); err != nil {
			return 0, err
		}
	}
	proposals, err := meta.GetGovernanceProposalSet(txn.Metadata())
	if err != nil {
		return 0, fmt.Errorf("get governance proposals: %w", err)
	}
	for _, proposal := range proposals {
		if err := add("proposal deposits", proposal.Deposit); err != nil {
			return 0, err
		}
	}

	current, err := meta.GetLatestEpoch(txn.Metadata())
	if err != nil {
		return 0, fmt.Errorf("get latest epoch: %w", err)
	}
	if current != nil {
		fees, err := a.feePots(txn, *current)
		if err != nil {
			return 0, err
		}
		if err := add("fee pots", fees); err != nil {
			return 0, err
		}
		donations, err := meta.SumNetworkDonationsForEpoch(
			current.EpochId, txn.Metadata(),
		)
		if err != nil {
			return 0, fmt.Errorf("sum pending donations: %w", err)
		}
		if err := add("pending donations", donations); err != nil {
			return 0, err
		}
	}
	if held > total {
		return 0, nil
	}
	return total - held, nil
}

// feePots is the fees held outside circulation during current: the fee pot
// the boundary into current retained for the reward round it pays at the next
// boundary, as stored in current's ADA pots row (fees carried through a
// replayed round included), and the fees current has collected so far. Without
// a pots row, the previous epoch's collected fees stand in for the retained
// pot.
func (a *NodeAdapter) feePots(
	txn *database.Txn,
	current models.Epoch,
) (uint64, error) {
	meta := a.db().Metadata()
	ldb := dbadapter.New(a.db())
	ltxn := dbadapter.Txn(txn)
	pots, err := meta.GetRewardAdaPots(current.EpochId, txn.Metadata())
	if err != nil {
		return 0, fmt.Errorf("get ADA pots of epoch %d: %w", current.EpochId, err)
	}
	var retained uint64
	switch {
	case pots != nil:
		retained = uint64(pots.Fees)
	case current.EpochId > 0:
		previous, err := meta.GetEpoch(current.EpochId-1, txn.Metadata())
		if err != nil {
			return 0, fmt.Errorf("get previous epoch: %w", err)
		}
		if previous != nil {
			retained, err = epochengine.RewardEpochFees(ldb, ltxn, *previous)
			if err != nil {
				return 0, fmt.Errorf("sum previous epoch fees: %w", err)
			}
		}
	}
	collected, err := epochengine.RewardEpochFees(ldb, ltxn, current)
	if err != nil {
		return 0, fmt.Errorf("sum current epoch fees: %w", err)
	}
	if collected > math.MaxUint64-retained {
		return 0, errors.New("fee pots overflow")
	}
	return retained + collected, nil
}

// Network returns current network supply and stake information.
func (a *NodeAdapter) Network(ctx context.Context) (NetworkInfo, error) {
	nodeCfg := a.ledgerState.CardanoNodeConfig()
	if nodeCfg == nil || nodeCfg.ShelleyGenesis() == nil {
		return NetworkInfo{}, errors.New("shelley genesis not available")
	}
	genesis := nodeCfg.ShelleyGenesis()
	maxSupply := genesis.MaxLovelaceSupply

	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	meta := db.Metadata()
	state, err := meta.GetNetworkState(txn.Metadata())
	if err != nil {
		return NetworkInfo{}, fmt.Errorf("get network state: %w", err)
	}
	treasury := uint64(0)
	reserves := uint64(0)
	if state != nil {
		treasury = uint64(state.Treasury)
		reserves = uint64(state.Reserves)
	}
	// Script-locked supply: lovelace held in live UTxOs whose payment
	// credential is a script.
	locked, err := a.db().Metadata().GetScriptLockedSupply(txn.Metadata())
	if err != nil {
		return NetworkInfo{}, fmt.Errorf(
			"get script-locked supply: %w",
			err,
		)
	}
	total := uint64(0)
	if reserves <= maxSupply {
		total = maxSupply - reserves
	}
	circulating, err := a.circulatingSupply(txn, total, treasury)
	if err != nil {
		return NetworkInfo{}, err
	}

	activeStakeEpoch := activeStakeLabel(a.ledgerState.CurrentEpoch())
	activeStake, err := meta.GetTotalActiveStake(
		activeStakeEpoch,
		"mark",
		txn.Metadata(),
	)
	if err != nil {
		return NetworkInfo{}, fmt.Errorf(
			"get active stake for epoch %d: %w",
			activeStakeEpoch,
			err,
		)
	}

	liveStake, err := a.liveStake(ctx, txn)
	if err != nil {
		return NetworkInfo{}, err
	}

	return NetworkInfo{
		Supply: NetworkSupplyInfo{
			Max: strconv.FormatUint(maxSupply, 10),
			Total: strconv.FormatUint(
				total,
				10,
			),
			Circulating: strconv.FormatUint(
				circulating,
				10,
			),
			Locked:   strconv.FormatUint(locked, 10),
			Treasury: strconv.FormatUint(treasury, 10),
			Reserves: strconv.FormatUint(reserves, 10),
		},
		Stake: NetworkStakeInfo{
			Live:   strconv.FormatUint(liveStake, 10),
			Active: strconv.FormatUint(activeStake, 10),
		},
	}, nil
}

// NetworkEras returns hard-fork era summaries. Times are seconds since the
// system start, as Blockfrost reports them. An era the chain forked through
// at once, as Preview does from Byron to Alonzo at slot 0, has no epochs but
// still has a summary of zero length at the end of the era before it; eras
// after the latest one with epochs have not begun and are left out.
func (a *NodeAdapter) NetworkEras() ([]NetworkEraInfo, error) {
	activeEras := a.ledgerState.ActiveEras()
	eraEpochs := make([][]models.Epoch, len(activeEras))
	reached := 0
	for i, era := range activeEras {
		epochs, err := a.db().Metadata().
			GetEpochsByEra(era.Id, nil)
		if err != nil {
			return nil, fmt.Errorf(
				"get epochs for era %s: %w",
				era.Name,
				err,
			)
		}
		eraEpochs[i] = epochs
		if len(epochs) > 0 {
			reached = i + 1
		}
	}
	if reached == 0 {
		return []NetworkEraInfo{}, nil
	}
	systemStart, err := a.ledgerState.SystemStart()
	if err != nil {
		return nil, fmt.Errorf("get system start: %w", err)
	}
	ret := make([]NetworkEraInfo, 0, reached)
	var bound NetworkEraBoundInfo
	for i, era := range activeEras[:reached] {
		params, err := eras.BuildEraParams(
			a.ledgerState.CardanoNodeConfig(),
			era,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"build era params for %s: %w",
				era.Name,
				err,
			)
		}
		epochs := eraEpochs[i]
		if len(epochs) == 0 {
			end := bound
			ret = append(ret, NetworkEraInfo{
				Era:   era.Name,
				Start: bound,
				End:   &end,
				Params: NetworkEraParamsInfo{
					EpochLength: params.EpochSize,
					SlotLength: wholeSlotSeconds(
						uint64(params.SlotLength.Milliseconds()), // #nosec G115 -- slot lengths are positive
					),
					SafeZone: params.SafeZoneSlots,
				},
			})
			continue
		}
		first := epochs[0]
		last := epochs[len(epochs)-1]
		startTime, err := a.ledgerState.SlotToTime(first.StartSlot)
		if err != nil {
			return nil, fmt.Errorf(
				"get era %s start time: %w",
				era.Name,
				err,
			)
		}
		endTime := startTime
		for _, epoch := range epochs {
			endTime = epochEndTime(endTime, epoch)
		}
		start := NetworkEraBoundInfo{
			Time:  int64(startTime.Sub(systemStart) / time.Second),
			Slot:  first.StartSlot,
			Epoch: first.EpochId,
		}
		bound = NetworkEraBoundInfo{
			Time:  int64(endTime.Sub(systemStart) / time.Second),
			Slot:  last.StartSlot + uint64(last.LengthInSlots),
			Epoch: last.EpochId + 1,
		}
		end := bound
		ret = append(ret, NetworkEraInfo{
			Era:   era.Name,
			Start: start,
			End:   &end,
			Params: NetworkEraParamsInfo{
				EpochLength: uint64(last.LengthInSlots),
				SlotLength:  wholeSlotSeconds(uint64(last.SlotLength)),
				SafeZone:    params.SafeZoneSlots,
			},
		})
	}
	return ret, nil
}

// wholeSlotSeconds rounds a slot length in milliseconds to the whole seconds
// Blockfrost reports, keeping a sub-second slot at one second.
func wholeSlotSeconds(slotLengthMs uint64) uint64 {
	seconds := (slotLengthMs + 500) / 1000
	if slotLengthMs > 0 && seconds == 0 {
		return 1
	}
	return seconds
}

func epochEndTime(startTime time.Time, epoch models.Epoch) time.Time {
	// Epoch length and slot length are protocol-bounded.
	// #nosec G115
	duration := time.Duration(epoch.LengthInSlots) *
		time.Duration(epoch.SlotLength) * time.Millisecond
	return startTime.Add(duration)
}

// Genesis returns Shelley genesis configuration values.
func (a *NodeAdapter) Genesis() (GenesisInfo, error) {
	nodeCfg := a.ledgerState.CardanoNodeConfig()
	if nodeCfg == nil || nodeCfg.ShelleyGenesis() == nil {
		return GenesisInfo{}, errors.New("shelley genesis not available")
	}
	genesis := nodeCfg.ShelleyGenesis()
	slotLength, _ := genesis.SlotLength.Float64()
	slotLengthSeconds := int(math.Round(slotLength))
	if slotLength > 0 && slotLengthSeconds == 0 {
		slotLengthSeconds = 1
	}
	return GenesisInfo{
		ActiveSlotsCoefficient: float32(a.ledgerState.ActiveSlotCoeff()),
		UpdateQuorum:           genesis.UpdateQuorum,
		MaxLovelaceSupply: strconv.FormatUint(
			genesis.MaxLovelaceSupply,
			10,
		),
		NetworkMagic:      int(genesis.NetworkMagic),
		EpochLength:       genesis.EpochLength,
		SystemStart:       int(genesis.SystemStart.Unix()),
		SlotsPerKESPeriod: genesis.SlotsPerKESPeriod,
		SlotLength:        slotLengthSeconds,
		MaxKESEvolutions:  genesis.MaxKESEvolutions,
		SecurityParam:     genesis.SecurityParam,
	}, nil
}

// Asset returns native asset information for a policy ID
// and raw asset name bytes. The quantity totals every live holding of the
// asset, so the reads run in one transaction bound to ctx and stop with it.
func (a *NodeAdapter) Asset(
	ctx context.Context,
	policyID string,
	assetName []byte,
) (AssetInfo, error) {
	policyIDBytes, err := hex.DecodeString(policyID)
	if err != nil {
		return AssetInfo{}, fmt.Errorf(
			"decode asset policy ID %q: %w",
			policyID,
			err,
		)
	}
	policyHash, err := lcommon.NewBlake2b224Checked(policyIDBytes)
	if err != nil {
		return AssetInfo{}, fmt.Errorf("asset policy ID %q: %w", policyID, err)
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	meta := db.Metadata()
	held, err := meta.AssetHeld(
		policyHash,
		assetName,
		txn.Metadata(),
	)
	if err != nil {
		return AssetInfo{}, fmt.Errorf(
			"check holdings of asset %s%x: %w",
			policyID,
			assetName,
			err,
		)
	}
	if !held {
		return AssetInfo{}, fmt.Errorf(
			"asset %s%x: %w",
			policyID,
			assetName,
			ErrAssetNotFound,
		)
	}
	quantity, err := meta.GetAssetQuantityByPolicyAndName(
		policyHash,
		assetName,
		txn.Metadata(),
	)
	if err != nil {
		return AssetInfo{}, fmt.Errorf(
			"get asset quantity by policy %s and name %x: %w",
			policyID,
			assetName,
			err,
		)
	}

	initialMintTxHash, mintOrBurnCount, err := meta.GetAssetMintBurnInfo(
		policyHash,
		assetName,
		txn.Metadata(),
	)
	if err != nil {
		return AssetInfo{}, fmt.Errorf(
			"get asset mint/burn info by policy %s and name %x: %w",
			policyID,
			assetName,
			err,
		)
	}

	info := AssetInfo{
		Asset:     policyID + hex.EncodeToString(assetName),
		PolicyID:  policyID,
		AssetName: hex.EncodeToString(assetName),
		Fingerprint: lcommon.NewAssetFingerprint(
			policyIDBytes, assetName,
		).String(),
		Quantity:        quantity.String(),
		MintOrBurnCount: mintOrBurnCount,
	}
	cip68, err := a.populateAssetCIP68Metadata(
		ctx,
		txn,
		&info,
		policyIDBytes,
		assetName,
	)
	if err != nil {
		return AssetInfo{}, err
	}
	if len(initialMintTxHash) > 0 {
		info.InitialMintTxHash = hex.EncodeToString(initialMintTxHash)
	}
	// Blockfrost reads CIP-25 metadata only for an asset without valid
	// CIP-68 metadata.
	if !cip68 {
		metadataTxHash, err := meta.GetAssetLatestMintTxWithMetadataLabel(
			policyHash,
			assetName,
			metadataLabelCIP25,
			txn.Metadata(),
		)
		if err != nil {
			return AssetInfo{}, fmt.Errorf(
				"get asset CIP-25 mint tx by policy %s and name %x: %w",
				policyID,
				assetName,
				err,
			)
		}
		if len(metadataTxHash) > 0 {
			if err := a.populateAssetOnchainMetadata(
				ctx,
				txn,
				&info,
				metadataTxHash,
				policyID,
				assetName,
			); err != nil {
				return AssetInfo{}, err
			}
		}
	}
	// The CIP-26 off-chain registry is independent of the mint transaction,
	// so this runs whether or not the asset has on-chain metadata.
	if err := a.populateAssetRegistryMetadata(
		txn.Metadata(),
		&info,
		policyID,
		assetName,
	); err != nil {
		return AssetInfo{}, err
	}
	return info, nil
}

// populateAssetOnchainMetadata resolves the CIP-25 on-chain metadata for an
// asset from the given mint transaction and fills the metadata fields on
// info. A mint transaction without (matching) metadata is not an error; the
// fields are simply left unset. A non-nil txn is reused so the read does not
// wait for a second pooled connection while the caller holds one.
func (a *NodeAdapter) populateAssetOnchainMetadata(
	ctx context.Context,
	txn *database.Txn,
	info *AssetInfo,
	metadataTxHash []byte,
	policyID string,
	assetName []byte,
) error {
	metadataCbor, err := a.db().
		GetTransactionMetadataByHash(ctx, metadataTxHash, txn)
	if err != nil {
		return fmt.Errorf(
			"get metadata of CIP-25 mint tx %x for asset %s%x: %w",
			metadataTxHash,
			policyID,
			assetName,
			err,
		)
	}
	if len(metadataCbor) == 0 {
		return nil
	}
	// A mint transaction without a CIP-25 (label 721) entry is normal; treat a
	// missing label as "no on-chain metadata" rather than an error.
	cborValue, err := labelcodec.RawValue(metadataCbor, metadataLabelCIP25)
	if err != nil {
		return nil //nolint:nilerr // missing metadata label is not an error
	}
	metadata, standard, ok := parseCIP25Metadata(
		cborValue,
		policyID,
		assetName,
	)
	if !ok {
		return nil
	}
	info.OnchainMetadata = &metadata
	info.OnchainMetadataStandard = &standard
	return nil
}

// AssetAddresses returns paginated addresses currently holding the given asset.
func (a *NodeAdapter) AssetAddresses(
	ctx context.Context,
	policyID string,
	assetName []byte,
	params PaginationParams,
) ([]AssetHolderInfo, int, error) {
	policy, err := decodePolicyID(policyID)
	if err != nil {
		return nil, 0, err
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	offset, ok := paginationOffset(params)
	if !ok {
		return nil, 0, ErrInvalidPaginationParameters
	}
	rows, total, err := db.AssetHolders(ctx, models.AssetHolderQuery{
		PolicyID:   policy[:],
		AssetName:  assetName,
		Descending: params.Order == PaginationOrderDesc,
		Limit:      params.Count,
		Offset:     offset,
	}, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get asset holders for %s%x: %w",
			policyID,
			assetName,
			err,
		)
	}
	if total == 0 {
		known, err := a.assetKnown(policy, assetName, txn.Metadata())
		if err != nil {
			return nil, 0, err
		}
		if !known {
			return nil, 0, fmt.Errorf(
				"asset %s%x: %w",
				policyID,
				assetName,
				ErrAssetNotFound,
			)
		}
		return []AssetHolderInfo{}, 0, nil
	}
	holders := make([]AssetHolderInfo, len(rows))
	for i := range rows {
		holders[i] = AssetHolderInfo{
			Address:  string(rows[i].Address),
			Quantity: rows[i].Quantity.String(),
		}
	}
	return holders, total, nil
}

// drepRatificationWait bounds how long a DRep request waits for the latest
// boundary's RATIFY decision, whose expiry marks decide which proposal
// deposits count toward DRep power.
const drepRatificationWait = 2 * time.Minute

func (a *NodeAdapter) waitEpochBoundaryJob(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, drepRatificationWait)
	defer cancel()
	if err := a.ledgerState.WaitEpochBoundaryJob(ctx); err != nil {
		return fmt.Errorf("wait for governance ratification: %w", err)
	}
	return nil
}

// DRep returns governance DRep information for the requested
// credential.
func (a *NodeAdapter) DRep(
	ctx context.Context,
	credential DRepCredential,
) (DRepInfo, error) {
	if err := a.waitEpochBoundaryJob(ctx); err != nil {
		return DRepInfo{}, err
	}
	db := a.db()
	txn := db.TransactionContext(ctx, false)
	defer txn.Release()
	if txn.Metadata() == nil {
		return DRepInfo{}, dbtypes.ErrNilTxn
	}
	if credential.Predefined != nil {
		return a.predefinedDRep(ctx, credential, txn)
	}
	for _, tag := range drepTags(credential) {
		info, err := a.drepByCredentialTag(ctx, credential, tag, txn)
		if !errors.Is(err, ErrDRepNotFound) {
			return info, err
		}
	}
	tag, found, err := a.delegatedDRepTag(credential, txn.Metadata())
	if err != nil {
		return DRepInfo{}, err
	}
	if !found {
		return DRepInfo{}, fmt.Errorf(
			"drep %x: %w", credential.Hash, ErrDRepNotFound,
		)
	}
	// A delegation target that never registered is not a DRep to the ledger:
	// it holds no voting power and, from protocol version 10, cannot be
	// delegated to. Blockfrost reports it active because db-sync creates a
	// drep_hash for it; reporting that would steer delegators to it.
	hasScript := tag == 1
	return DRepInfo{
		DRepID:    credential.ID,
		Hex:       drepHexID(credential, hasScript),
		Amount:    "0",
		HasScript: hasScript,
	}, nil
}

// predefinedDRep returns the special always-abstain /
// always-no-confidence DRep summary. These carry no credential, never
// register, retire, or expire, and have no activity epochs.
func (a *NodeAdapter) predefinedDRep(
	ctx context.Context,
	credential DRepCredential,
	txn *database.Txn,
) (DRepInfo, error) {
	drepType := *credential.Predefined
	db := a.db()
	powers, err := db.Metadata().
		GetDRepVotingPowerByType([]uint64{drepType}, 0, txn.Metadata())
	if err != nil {
		return DRepInfo{}, fmt.Errorf(
			"get predefined drep voting power: %w",
			err,
		)
	}
	power := powers[drepType]
	// AlwaysAbstain never gains deposit power (see
	// governance.ActiveProposalDepositDRepPower); only look it up for
	// AlwaysNoConfidence.
	if drepType == models.DrepTypeAlwaysNoConfidence {
		_, depositPower, err := governance.ActiveProposalDepositDRepPower(
			ctx,
			dbadapter.New(db),
			dbadapter.Txn(txn),
			a.ledgerState.CurrentEpoch(),
			0,
		)
		if err != nil {
			return DRepInfo{}, fmt.Errorf(
				"get active proposal deposit voting power: %w",
				err,
			)
		}
		power += depositPower
	}
	return DRepInfo{
		DRepID: credential.ID,
		Hex:    "",
		Amount: strconv.FormatUint(power, 10),
		Active: true,
	}, nil
}

// drepInactivityPeriod returns the Conway-era drep_activity protocol
// parameter (epochs of inactivity before a DRep expires) from the current
// ledger state. The second return reports whether a value was available; see
// drepInactivityFromPParams.
func (a *NodeAdapter) drepInactivityPeriod() (uint64, bool) {
	return drepInactivityFromPParams(
		a.ledgerState.GetCurrentPParams(),
	)
}

// drepStatus derives the Blockfrost retirement/expiry view of a DRep
// row. A DRep with no recorded activity falls back to its registration
// epoch, and a retired DRep's retirement counts as activity. Expiry is the
// ledger's expiry epoch, which dormant epochs extend; Blockfrost's last
// activity plus drep_activity ignores them and reports expired a DRep whose
// stake the ledger still counts. Only a row with no stored expiry derives one
// from drep_activity.
func drepStatus(
	active bool,
	lastActivityEpoch uint64,
	expiryEpoch uint64,
	registrationEpoch uint64,
	retirementEpoch uint64,
	currentEpoch uint64,
	inactivityPeriod uint64,
	inactivityKnown bool,
) (retired bool, expired bool, lastActive uint64) {
	retired = !active
	lastActive = lastActivityEpoch
	if lastActive == 0 {
		lastActive = registrationEpoch
	}
	if retired {
		lastActive = max(lastActive, retirementEpoch)
	}
	// Derive an expiry only when the era actually reports drep_activity.
	// Gating on "inactivityPeriod > 0" instead would conflate an era with no
	// DRep semantics against a chain that set drep_activity to 0, where a
	// DRep expires the epoch after it last acted.
	switch {
	case retired:
	case expiryEpoch > 0:
		expired = expiryEpoch < currentEpoch
	case inactivityKnown:
		expired = lastActive+inactivityPeriod < currentEpoch
	}
	return retired, expired, lastActive
}

func (a *NodeAdapter) drepByCredentialTag(
	ctx context.Context,
	credential DRepCredential,
	credentialTag uint8,
	txn *database.Txn,
) (DRepInfo, error) {
	db := a.db()
	drep, err := db.GetDrepByCredential(
		ctx,
		credentialTag,
		credential.Hash,
		true,
		txn,
	)
	if err != nil {
		if errors.Is(err, models.ErrDrepNotFound) {
			return DRepInfo{}, fmt.Errorf(
				"drep %x: %w",
				credential.Hash,
				ErrDRepNotFound,
			)
		}
		return DRepInfo{}, fmt.Errorf(
			"get drep %x: %w",
			credential.Hash,
			err,
		)
	}
	hasScript := credentialTag == 1
	// expiryEpoch 0: this point-in-time API query is not gated by the
	// CIP-0163 epoch-boundary tally (see ledger/governance for that path).
	power, err := db.GetDRepVotingPower(
		ctx,
		credentialTag,
		credential.Hash,
		0,
		txn,
	)
	if err != nil {
		return DRepInfo{}, fmt.Errorf(
			"get drep voting power %x: %w",
			credential.Hash,
			err,
		)
	}
	currentEpoch := a.ledgerState.CurrentEpoch()
	// Fold in any active governance proposal's deposit escrowed to a return
	// account delegating to this DRep, matching the deposit-inclusive tally
	// ledger/governance uses for ratification (CIP-1694).
	drepDepositPower, _, err := governance.ActiveProposalDepositDRepPower(
		ctx,
		dbadapter.New(db),
		dbadapter.Txn(txn),
		currentEpoch,
		0,
	)
	if err != nil {
		return DRepInfo{}, fmt.Errorf(
			"get active proposal deposit voting power %x: %w",
			credential.Hash,
			err,
		)
	}
	power += drepDepositPower[models.StakeCredentialRef{
		Tag: credentialTag,
		Key: credential.Hash,
	}.MapKey()]

	// The most recent registration certificate is the active_epoch
	// source; drep.added_slot is overwritten by update and
	// deregistration certificates. Rows without certificate history
	// (core mode or pre-backfill databases) fall back to added_slot.
	regSlot, err := db.Metadata().GetDrepLastRegistrationSlot(
		credentialTag, credential.Hash, txn.Metadata(),
	)
	if err != nil {
		return DRepInfo{}, fmt.Errorf(
			"get drep last registration slot %x: %w",
			credential.Hash,
			err,
		)
	}
	if regSlot == 0 {
		regSlot = drep.AddedSlot
	}
	registrationEpoch, err := a.ledgerState.SlotToEpoch(regSlot)
	if err != nil {
		return DRepInfo{}, fmt.Errorf(
			"get DRep registration epoch for slot %d: %w",
			regSlot,
			err,
		)
	}

	// Only a deregistration certificate gives a retirement epoch: a DRep
	// made inactive without one keeps its last activity as last_active.
	var retirementEpoch uint64
	if !drep.Active {
		retirementSlot, found, err := db.Metadata().GetDrepRetirementSlot(
			credentialTag, credential.Hash, txn.Metadata(),
		)
		if err != nil {
			return DRepInfo{}, fmt.Errorf(
				"get drep retirement slot %x: %w",
				credential.Hash,
				err,
			)
		}
		if found {
			retirement, err := a.ledgerState.SlotToEpoch(retirementSlot)
			if err != nil {
				return DRepInfo{}, fmt.Errorf(
					"get DRep retirement epoch for slot %d: %w",
					retirementSlot,
					err,
				)
			}
			retirementEpoch = retirement.EpochId
		}
	}

	inactivityPeriod, inactivityKnown := a.drepInactivityPeriod()
	retired, expired, lastActive := drepStatus(
		drep.Active,
		drep.LastActivityEpoch,
		drep.ExpiryEpoch,
		registrationEpoch.EpochId,
		retirementEpoch,
		currentEpoch,
		inactivityPeriod,
		inactivityKnown,
	)

	regEpoch := registrationEpoch.EpochId
	return DRepInfo{
		DRepID:          credential.ID,
		Hex:             drepHexID(credential, hasScript),
		Amount:          strconv.FormatUint(power, 10),
		Active:          !retired,
		ActiveEpoch:     &regEpoch,
		HasScript:       hasScript,
		Retired:         retired,
		Expired:         expired,
		LastActiveEpoch: &lastActive,
	}, nil
}

// drepHexID echoes the identifier form the caller used: CIP-129 inputs carry
// the credential-type prefix byte in hex, legacy inputs the bare 28-byte hash.
func drepHexID(credential DRepCredential, hasScript bool) string {
	if !credential.CIP129 {
		return hex.EncodeToString(credential.Hash)
	}
	return hex.EncodeToString(
		append([]byte{cip129DRepHeader(hasScript)}, credential.Hash...),
	)
}

// cip129DRepHeader returns the CIP-129 governance-credential header
// byte for a DRep: 0x22 for a key-hash credential, 0x23 for a script
// hash.
func cip129DRepHeader(hasScript bool) byte {
	if hasScript {
		return 0x23
	}
	return 0x22
}

// DReps returns the paginated DRep list. Default ordering follows the
// credential's first on-chain appearance; order_by=amount sorts by
// delegated voting power with appearance order as the tie-break. The
// special always-abstain / always-no-confidence DReps are interleaved
// at the position of their first delegation, matching hosted
// Blockfrost.
func (a *NodeAdapter) DReps(
	ctx context.Context,
	params DRepListParams,
) ([]DRepListItemInfo, int, error) {
	if err := a.waitEpochBoundaryJob(ctx); err != nil {
		return nil, 0, err
	}
	db := a.db()
	// Read every query from one snapshot so a block committed
	// mid-request cannot mix two chain states in the response.
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	meta := db.Metadata()
	currentEpoch := a.ledgerState.CurrentEpoch()
	inactivity, inactivityKnown := a.drepInactivityPeriod()
	desc := params.Pagination.Order == PaginationOrderDesc
	offset, ok := paginationOffset(params.Pagination)
	if !ok {
		return []DRepListItemInfo{}, 0, nil
	}
	var powerAdjustments []models.DrepPowerAdjustment
	if params.OrderByAmount {
		refPower, noConfidencePower, err := governance.
			ActiveProposalDepositDRepPower(
				ctx,
				dbadapter.New(db),
				dbadapter.Txn(txn),
				currentEpoch,
				0,
			)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"get active proposal deposit voting power: %w", err,
			)
		}
		powerAdjustments = make([]models.DrepPowerAdjustment, 0, len(refPower)+1)
		for key, amount := range refPower {
			if len(key) == 0 || amount == 0 {
				continue
			}
			powerAdjustments = append(powerAdjustments, models.DrepPowerAdjustment{
				CredentialTag: key[0],
				Credential:    []byte(key[1:]),
				Amount:        amount,
			})
		}
		if noConfidencePower > 0 {
			predefined := uint64(models.DrepTypeAlwaysNoConfidence)
			powerAdjustments = append(powerAdjustments, models.DrepPowerAdjustment{
				Predefined: &predefined,
				Amount:     noConfidencePower,
			})
		}
	}
	dreps, total, err := meta.GetDrepsPage(models.DrepListPageQuery{
		CurrentEpoch:     currentEpoch,
		InactivityPeriod: inactivity,
		InactivityKnown:  inactivityKnown,
		Retired:          params.Retired,
		Expired:          params.Expired,
		Descending:       desc,
		OrderByAmount:    params.OrderByAmount,
		PowerAdjustments: powerAdjustments,
		Limit:            params.Pagination.Count,
		Offset:           offset,
	}, txn.Metadata())
	if err != nil {
		return nil, 0, fmt.Errorf("get dreps: %w", err)
	}

	type entry struct {
		predefined *uint64
		credential []byte
		tag        uint8
		id         uint
		firstSeen  uint64
		anchorURL  string
		anchorHash []byte
		retired    bool
		expired    bool
		lastActive *uint64
		amount     uint64
		// unregistered has no voting power to look up.
		unregistered bool
	}
	entries := make([]entry, 0, len(dreps)+2)
	for i := range dreps {
		drep := dreps[i]
		if drep.Predefined != nil {
			entries = append(entries, entry{
				predefined: drep.Predefined,
				firstSeen:  drep.FirstSeenSlot,
				amount:     drep.Amount,
			})
			continue
		}
		// The most recent registration certificate is the active_epoch
		// source; storage has already resolved its epoch for this page.
		registrationEpoch := drep.RegistrationEpoch
		if drep.Unregistered {
			// A credential that was only delegated to is listed, as
			// Blockfrost lists it, but it never registered: not retired,
			// not expired, never acted, and without voting power.
			entries = append(entries, entry{
				credential:   drep.Credential,
				tag:          drep.CredentialTag,
				firstSeen:    drep.FirstSeenSlot,
				unregistered: true,
			})
			continue
		}
		retired, expired, lastActive := drepStatus(
			drep.Active,
			drep.LastActivityEpoch,
			drep.ExpiryEpoch,
			registrationEpoch,
			drep.RetirementEpoch,
			currentEpoch,
			inactivity,
			inactivityKnown,
		)
		entries = append(entries, entry{
			credential: drep.Credential,
			tag:        drep.CredentialTag,
			id:         drep.ID,
			firstSeen:  drep.FirstSeenSlot,
			anchorURL:  drep.AnchorURL,
			anchorHash: drep.AnchorHash,
			retired:    retired,
			expired:    expired,
			lastActive: &lastActive,
			amount:     drep.Amount,
		})
	}

	fillAmounts := func(items []entry) error {
		refs := make([]models.StakeCredentialRef, 0, len(items))
		specialTypes := make([]uint64, 0, 2)
		for i := range items {
			if items[i].predefined != nil {
				specialTypes = append(
					specialTypes, *items[i].predefined,
				)
				continue
			}
			if items[i].unregistered {
				continue
			}
			refs = append(refs, models.StakeCredentialRef{
				Tag: items[i].tag,
				Key: items[i].credential,
			})
		}
		// Both lookups declare their own error so the closure never
		// writes through the enclosing err, which the caller reads on
		// unrelated paths.
		powers := map[string]uint64{}
		if len(refs) > 0 {
			batch, batchErr := meta.GetDRepVotingPowerBatch(
				refs, 0, txn.Metadata(),
			)
			if batchErr != nil {
				return fmt.Errorf(
					"get drep voting power batch: %w", batchErr,
				)
			}
			powers = batch
		}
		typePowers := map[uint64]uint64{}
		if len(specialTypes) > 0 {
			byType, typeErr := meta.GetDRepVotingPowerByType(
				specialTypes, 0, txn.Metadata(),
			)
			if typeErr != nil {
				return fmt.Errorf(
					"get predefined drep voting power: %w", typeErr,
				)
			}
			typePowers = byType
		}
		// Fold in any active governance proposal's deposit escrowed to a
		// return account delegating to a listed DRep (or AlwaysNoConfidence),
		// matching the deposit-inclusive tally
		// ledger/governance uses for ratification
		// (CIP-1694). AlwaysAbstain never gains
		// deposit power, so typePowers' AlwaysAbstain entry is untouched.
		depositRefPower, depositNoConfidencePower, depositErr := governance.
			ActiveProposalDepositDRepPower(
				ctx,
				dbadapter.New(db),
				dbadapter.Txn(txn),
				currentEpoch,
				0,
			)
		if depositErr != nil {
			return fmt.Errorf(
				"get active proposal deposit voting power: %w", depositErr,
			)
		}
		for key, amount := range depositRefPower {
			powers[key] += amount
		}
		if depositNoConfidencePower > 0 {
			existing := typePowers[models.DrepTypeAlwaysNoConfidence]
			typePowers[models.DrepTypeAlwaysNoConfidence] = existing + depositNoConfidencePower
		}
		for i := range items {
			if items[i].predefined != nil {
				items[i].amount = typePowers[*items[i].predefined]
				continue
			}
			if items[i].unregistered {
				continue
			}
			ref := models.StakeCredentialRef{
				Tag: items[i].tag,
				Key: items[i].credential,
			}
			items[i].amount = powers[ref.MapKey()]
		}
		return nil
	}

	page := entries

	if !params.OrderByAmount {
		if err := fillAmounts(page); err != nil {
			return nil, 0, err
		}
	}

	retiredRefs := make([]models.StakeCredentialRef, 0, len(page))
	for i := range page {
		item := &page[i]
		if item.predefined == nil && item.retired && item.anchorURL == "" {
			retiredRefs = append(
				retiredRefs,
				models.NewStakeCredentialRef(item.tag, item.credential),
			)
		}
	}
	lastAnchors, err := meta.GetDrepLastCertificateAnchors(
		retiredRefs, txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get drep last anchors: %w", err)
	}
	anchors := make([]models.OffchainMetadataPointer, 0, len(page))
	for i := range page {
		item := &page[i]
		if item.predefined != nil {
			continue
		}
		if item.retired && item.anchorURL == "" {
			anchor := lastAnchors[models.NewStakeCredentialRef(
				item.tag, item.credential,
			).MapKey()]
			item.anchorURL, item.anchorHash = anchor.URL, anchor.Hash
		}
		if item.anchorURL != "" {
			anchors = append(anchors, models.OffchainMetadataPointer{
				URL: item.anchorURL, Hash: item.anchorHash,
			})
		}
	}
	anchorDocs, err := a.drepAnchorDocs(anchors, txn.Metadata())
	if err != nil {
		// Metadata is best-effort in a listing: serve the DReps without it
		// rather than fail the page, but log so a broken cache is visible.
		slog.Debug(
			"drep anchor metadata lookup failed",
			"component", "blockfrost",
			"error", err,
		)
		anchorDocs = nil
	}

	ret := make([]DRepListItemInfo, 0, len(page))
	for i := range page {
		item := &page[i]
		if item.predefined != nil {
			drepID := "drep_always_abstain"
			if *item.predefined == models.DrepTypeAlwaysNoConfidence {
				drepID = "drep_always_no_confidence"
			}
			ret = append(ret, DRepListItemInfo{
				DRepID: drepID,
				Hex:    "",
				Amount: strconv.FormatUint(item.amount, 10),
			})
			continue
		}
		hasScript := item.tag == 1
		payload := append(
			[]byte{cip129DRepHeader(hasScript)},
			item.credential...,
		)
		drepID, err := bech32EncodeData("drep", payload)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"encode drep id %x: %w",
				item.credential,
				err,
			)
		}
		ret = append(ret, DRepListItemInfo{
			DRepID:          drepID,
			Hex:             hex.EncodeToString(payload),
			Amount:          strconv.FormatUint(item.amount, 10),
			HasScript:       hasScript,
			Retired:         item.retired,
			Expired:         item.expired,
			LastActiveEpoch: item.lastActive,
			Metadata: drepAnchorMetadata(
				item.anchorURL, item.anchorHash, anchorDocs,
			),
		})
	}
	return ret, total, nil
}

// drepAnchorSources are the off-chain cache sources a DRep's anchor
// document can be stored under, in order of preference. Pointer discovery
// queues an anchor once per table that holds it (drep, registration_drep,
// update_drep), and a retired DRep's anchor is only in the certificate
// tables. The anchor hash authenticates the document, so a copy fetched
// under any of these sources is the same document.
var drepAnchorSources = []string{
	models.OffchainMetadataSourceDrep,
	models.OffchainMetadataSourceDrepRegistration,
	models.OffchainMetadataSourceDrepUpdate,
}

// drepAnchorKey keys a pointer the way pointer discovery stores it, with
// the URL trimmed.
func drepAnchorKey(url string, hash []byte) string {
	return strings.TrimSpace(url) + "\x00" + string(hash)
}

// preferDrepAnchorDoc reports whether candidate should replace current
// for one (url, hash) pointer: a fetched document beats one that is not,
// and otherwise the earlier source in drepAnchorSources wins.
func preferDrepAnchorDoc(current, candidate *models.OffchainMetadata) bool {
	if current == nil {
		return true
	}
	return candidate.Status == models.OffchainMetadataStatusFetched &&
		current.Status != models.OffchainMetadataStatusFetched
}

// drepAnchorDocs loads the cached documents behind anchors from every DRep
// anchor source in one query, keyed by drepAnchorKey and resolved with
// preferDrepAnchorDoc.
func (a *NodeAdapter) drepAnchorDocs(
	anchors []models.OffchainMetadataPointer,
	txn dbtypes.Txn,
) (map[string]*models.OffchainMetadata, error) {
	docs, err := a.db().Metadata().GetOffchainMetadataByPointers(
		drepAnchorSources, anchors, txn,
	)
	if err != nil {
		return nil, err
	}
	rank := make(map[string]int, len(drepAnchorSources))
	for i, source := range drepAnchorSources {
		rank[source] = i
	}
	// Visit the sources in preference order, so preferDrepAnchorDoc's
	// tie on status falls to the earlier source.
	slices.SortStableFunc(docs, func(x, y models.OffchainMetadata) int {
		return rank[x.SourceType] - rank[y.SourceType]
	})
	ret := make(map[string]*models.OffchainMetadata, len(docs))
	for i := range docs {
		doc := &docs[i]
		key := drepAnchorKey(doc.URL, doc.Hash)
		if preferDrepAnchorDoc(ret[key], doc) {
			ret[key] = doc
		}
	}
	return ret, nil
}

// drepAnchorDoc returns the cached document behind one DRep anchor,
// resolved across drepAnchorSources like drepAnchorDocs.
func (a *NodeAdapter) drepAnchorDoc(
	url string,
	hash []byte,
	txn dbtypes.Txn,
) (*models.OffchainMetadata, error) {
	docs, err := a.drepAnchorDocs(
		[]models.OffchainMetadataPointer{{URL: url, Hash: hash}}, txn,
	)
	if err != nil {
		return nil, err
	}
	return docs[drepAnchorKey(url, hash)], nil
}

// drepAnchorMetadata builds a DRep list item's metadata from docs. It
// returns nil when the DRep has no anchor or its document has not been
// fetched successfully.
func drepAnchorMetadata(
	anchorURL string,
	anchorHash []byte,
	docs map[string]*models.OffchainMetadata,
) *DRepMetadataInfo {
	if anchorURL == "" {
		return nil
	}
	doc := docs[drepAnchorKey(anchorURL, anchorHash)]
	if doc == nil ||
		doc.Status != models.OffchainMetadataStatusFetched ||
		len(doc.Content) == 0 {
		return nil
	}
	ret := &DRepMetadataInfo{
		URL:   anchorURL,
		Hash:  hex.EncodeToString(anchorHash),
		Bytes: "\\x" + hex.EncodeToString(doc.Content),
	}
	if json.Valid(doc.Content) {
		ret.JSONMetadata = json.RawMessage(doc.Content)
	}
	return ret
}

// liveStake returns the delegated stake across every active pool, the
// network-wide live-stake total, read within txn so it stays in the same
// snapshot as the caller's other reads.
//
// The database ranks every pool registration and retirement certificate to
// find the active pools, then sums their pool_live_stake rows. The total is
// cached under the tip stored in the snapshot it was read from (see
// tipCacheKey): requests at one tip share one computation, and a block
// applied or rolled back moves the tip and so recomputes it. The tip is read
// from txn rather than from the ledger, whose tip can leave and return to the
// same point while txn's snapshot is read.
func (a *NodeAdapter) liveStake(
	ctx context.Context,
	txn *database.Txn,
) (uint64, error) {
	db := a.db()
	tip, err := db.GetTip(txn)
	if err != nil {
		return 0, fmt.Errorf("get tip: %w", err)
	}
	return a.liveStakeTotal.get(
		ctx,
		tipCacheKey{slot: tip.Point.Slot, hash: string(tip.Point.Hash)},
		func() (uint64, error) {
			total, err := db.Metadata().GetActivePoolStakeTotal(txn.Metadata())
			if err != nil {
				return 0, fmt.Errorf("get active pool stake total: %w", err)
			}
			rewards, err := db.Metadata().
				GetActivePoolRewardBalanceTotal(txn.Metadata())
			if err != nil {
				return 0, fmt.Errorf(
					"get active pool reward balance total: %w", err,
				)
			}
			return addCoin(total, rewards)
		},
	)
}

func addCoin(a, b uint64) (uint64, error) {
	if b > math.MaxUint64-a {
		return 0, errors.New("coin amount overflows uint64")
	}
	return a + b, nil
}

// offchainFetchError maps a failed off-chain metadata cache row to
// Blockfrost's error object, matching the hosted API's codes and
// message formats. sourceLabel names the source in the message ("Pool",
// "Drep", "Voting Anchor"); the sources share this cache and this error
// classification, and their messages differ only by this label.
func offchainFetchError(
	sourceLabel string,
	url string,
	expectedHash []byte,
	doc *models.OffchainMetadata,
) *OffchainFetchErrorInfo {
	// LastError and LastHTTPStatus describe the most recent fetch
	// attempt; BodyHash persists across attempts and is only
	// meaningful for the hash-mismatch case.
	switch {
	case doc.LastError == models.OffchainFetchErrHashMismatch:
		return &OffchainFetchErrorInfo{
			Code: "HASH_MISMATCH",
			Message: fmt.Sprintf(
				"Hash mismatch when fetching metadata from %s. "+
					"Expected %q but got %q.",
				url,
				hex.EncodeToString(expectedHash),
				hex.EncodeToString(doc.BodyHash),
			),
		}
	case strings.HasPrefix(
		doc.LastError, models.OffchainFetchErrBodyTooLargePrefix,
	):
		return &OffchainFetchErrorInfo{
			Code: "SIZE_EXCEEDED",
			Message: fmt.Sprintf(
				"Error Offchain %s: Size error when fetching "+
					"metadata from %s.",
				sourceLabel,
				url,
			),
		}
	case strings.HasPrefix(
		doc.LastError, models.OffchainFetchErrDecodeErrorPrefix,
	):
		return &OffchainFetchErrorInfo{
			Code: "DECODE_ERROR",
			Message: fmt.Sprintf(
				"Error Offchain %s: JSON decode error when "+
					"fetching metadata from %s.",
				sourceLabel,
				url,
			),
		}
	case strings.HasPrefix(
		doc.LastError, models.OffchainFetchErrBadContentTypePrefix,
	):
		return &OffchainFetchErrorInfo{
			Code: "HTTP_RESPONSE_ERROR",
			Message: fmt.Sprintf(
				"Error Offchain %s: HTTP Response error from %s: "+
					"expected JSON, but got : %q",
				sourceLabel,
				url,
				strings.TrimPrefix(
					doc.LastError,
					models.OffchainFetchErrBadContentTypePrefix,
				),
			),
		}
	case doc.LastHTTPStatus > 0 && doc.LastHTTPStatus != http.StatusOK:
		statusText := http.StatusText(int(doc.LastHTTPStatus))
		return &OffchainFetchErrorInfo{
			Code: "HTTP_RESPONSE_ERROR",
			Message: fmt.Sprintf(
				"Error Offchain %s: HTTP Response error from %s "+
					"resulted in HTTP status code : %d %q",
				sourceLabel,
				url,
				doc.LastHTTPStatus,
				statusText,
			),
		}
	default:
		return &OffchainFetchErrorInfo{
			Code: "CONNECTION_ERROR",
			Message: fmt.Sprintf(
				"Error Offchain %s: Connection failure error when "+
					"fetching metadata from %s.",
				sourceLabel,
				url,
			),
		}
	}
}

// PoolsExtended returns the current active pools with
// extended details.
// parsePoolID parses a pool identifier in bech32 ("pool1...") or raw
// 56-character hex form into the 28-byte pool key hash.
func parsePoolID(id string) ([]byte, error) {
	if len(id) == 56 {
		if hash, err := hex.DecodeString(id); err == nil {
			return hash, nil
		}
	}
	hrp, data, err := bech32.Decode(id)
	if err != nil {
		return nil, fmt.Errorf("decode pool bech32: %w", ErrInvalidPoolID)
	}
	if strings.ToLower(hrp) != "pool" {
		return nil, fmt.Errorf("pool prefix %q: %w", hrp, ErrInvalidPoolID)
	}
	payload, err := bech32.ConvertBits(data, 5, 8, false)
	if err != nil || len(payload) != 28 {
		return nil, fmt.Errorf("pool payload: %w", ErrInvalidPoolID)
	}
	return payload, nil
}

// PoolsRetiring returns the paginated list of pools with a pending
// retirement: a retirement certificate for a future epoch that has not
// been cancelled by a later re-registration. Entries are ordered by
// retirement epoch and then announcement position, matching hosted
// Blockfrost.
func (a *NodeAdapter) PoolsRetiring(
	ctx context.Context,
	params PaginationParams,
) ([]PoolRetiringInfo, int, error) {
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	current, err := a.currentEpochNumberAt(txn)
	if err != nil {
		return nil, 0, err
	}

	offset, ok := paginationOffset(params)
	if !ok {
		return []PoolRetiringInfo{}, 0, nil
	}
	rows, total, err := db.Metadata().GetRetiringPoolsPage(
		current,
		params.Count,
		offset,
		params.Order == PaginationOrderDesc,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get retiring pools: %w", err)
	}
	ret := make([]PoolRetiringInfo, 0, len(rows))
	for _, row := range rows {
		poolKeyHash, err := lcommon.NewBlake2b224Checked(row.PoolKeyHash)
		if err != nil {
			return nil, 0, fmt.Errorf("retiring pool key hash: %w", err)
		}
		poolID := lcommon.PoolId(poolKeyHash)
		ret = append(ret, PoolRetiringInfo{
			PoolID: poolID.String(),
			Epoch:  row.Epoch,
		})
	}
	return ret, total, nil
}

// PoolMetadata returns the registered metadata for the requested pool:
// the on-chain anchor from the latest registration plus the off-chain
// document fields when the cached fetch succeeded.
func (a *NodeAdapter) PoolMetadata(
	ctx context.Context,
	poolID string,
) (PoolMetadataInfo, error) {
	poolKeyHash, err := parsePoolID(poolID)
	if err != nil {
		return PoolMetadataInfo{}, err
	}

	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()

	pool, err := db.Metadata().GetPool(
		lcommon.PoolKeyHash(poolKeyHash), true, txn.Metadata(),
	)
	if err != nil {
		return PoolMetadataInfo{}, fmt.Errorf(
			"get pool %x: %w", poolKeyHash, err,
		)
	}
	// The metadata store returns (nil, nil) for unknown pools.
	if pool == nil {
		return PoolMetadataInfo{}, fmt.Errorf(
			"pool %x: %w", poolKeyHash, models.ErrPoolNotFound,
		)
	}

	var metadataURL string
	var metadataHash []byte
	if len(pool.Registration) > 0 {
		metadataURL = pool.Registration[0].MetadataUrl
		metadataHash = pool.Registration[0].MetadataHash
	}

	ret := PoolMetadataInfo{
		PoolID: lcommon.PoolId(
			lcommon.NewBlake2b224(poolKeyHash),
		).String(),
		Hex: hex.EncodeToString(poolKeyHash),
	}
	if metadataURL == "" {
		return ret, nil
	}
	url := metadataURL
	hash := hex.EncodeToString(metadataHash)
	ret.URL = &url
	ret.Hash = &hash

	doc, err := db.Metadata().GetOffchainMetadata(
		models.OffchainMetadataSourcePool,
		metadataURL,
		metadataHash,
		txn.Metadata(),
	)
	if err != nil {
		return PoolMetadataInfo{}, fmt.Errorf(
			"get offchain metadata for pool %x: %w", poolKeyHash, err,
		)
	}
	if doc == nil || doc.Status == models.OffchainMetadataStatusPending {
		return ret, nil
	}
	if doc.Status == models.OffchainMetadataStatusFailed {
		ret.Error = offchainFetchError(
			"Pool", metadataURL, metadataHash, doc,
		)
		return ret, nil
	}
	// Validation now happens in the fetcher at fetch time
	// (internal/offchainmetadata.ValidatePoolMetadata, invoked from
	// fetchOne): a hash-valid pool document that is oversized or fails
	// stake-pool schema validation is persisted with Status ==
	// OffchainMetadataStatusFailed and a classified LastError, handled by
	// the branch above. Content reaching this point from a fetch
	// performed under the current code is already known-valid.
	//
	// Rows persisted as "fetched" before this validation existed were
	// never checked, so this defensive re-validation is a read-time
	// fallback that keeps already-cached legacy documents (empty
	// content, "{}", a missing field, an over-length field, or an
	// over-limit body that happened to still match its on-chain hash)
	// from serving as if they were valid. It is a no-op for any row
	// fetched under the current code, since such content already passed
	// this exact validator once.
	fields, err := offchainmetadata.ValidatePoolMetadata(doc.Content)
	if err != nil {
		legacyFailure := &models.OffchainMetadata{LastError: err.Error()}
		ret.Error = offchainFetchError(
			"Pool", metadataURL, metadataHash, legacyFailure,
		)
		return ret, nil
	}
	ret.Name = &fields.Name
	ret.Description = &fields.Description
	ret.Ticker = &fields.Ticker
	ret.Homepage = &fields.Homepage
	return ret, nil
}

// PoolsExtended returns the current active pools with the fields required
// by the Blockfrost OpenAPI 0.1.90 pool_list_extended schema (active/live
// stake, blocks_minted, live_saturation, margin/pledge/cost, and the
// nullable off-chain metadata object).
func (a *NodeAdapter) PoolsExtended(
	ctx context.Context,
	params PaginationParams,
) (
	[]PoolExtendedInfo, int, error,
) {
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()

	poolKeyHashes, total, err := a.activePoolKeyHashPage(
		ctx, db, txn, params,
	)
	if err != nil {
		return nil, 0, err
	}
	if len(poolKeyHashes) == 0 {
		return []PoolExtendedInfo{}, total, nil
	}
	poolHashes := make([]lcommon.PoolKeyHash, 0, len(poolKeyHashes))
	for _, poolKeyHash := range poolKeyHashes {
		poolHash, err := lcommon.NewBlake2b224Checked(poolKeyHash)
		if err != nil {
			return nil, 0, fmt.Errorf("active pool key hash: %w", err)
		}
		poolHashes = append(poolHashes, lcommon.PoolKeyHash(poolHash))
	}

	// The maintained pool_live_stake rows already hold each pool's UTxO
	// stake plus its delegators' reward balances, as pool detail reads
	// them. Summing reward balances per pool here instead joins every
	// pending reward credit of the credited rounds, which takes tens of
	// seconds on a synced network.
	liveStakeByPool, _, err := db.Metadata().GetPoolLiveStakes(
		poolKeyHashes,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get live stake by pools: %w",
			err,
		)
	}

	activeStakeByPool := make(map[string]uint64, len(poolKeyHashes))
	activeStakeEpoch := activeStakeLabel(a.ledgerState.CurrentEpoch())
	snapshots, err := db.Metadata().GetPoolStakeSnapshotsForPools(
		activeStakeEpoch,
		"mark",
		poolKeyHashes,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get pool stake snapshots for epoch %d: %w",
			activeStakeEpoch,
			err,
		)
	}
	for _, snapshot := range snapshots {
		activeStakeByPool[hex.EncodeToString(snapshot.PoolKeyHash)] = uint64(
			snapshot.TotalStake,
		)
	}

	// live_saturation is a required, non-nullable float in the OpenAPI
	// schema (0.0 is itself a legitimate saturation value), so there is
	// no schema-compatible placeholder for "protocol parameters
	// unavailable"; propagate the error instead of guessing, matching
	// PoolDetail (adapter_pool_detail.go).
	protocolParams, err := a.CurrentProtocolParams()
	if err != nil {
		return nil, 0, fmt.Errorf("get protocol parameters: %w", err)
	}
	totalActiveStake, err := db.Metadata().GetTotalActiveStake(
		activeStakeEpoch, "mark", txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get total active stake: %w", err)
	}
	// live_saturation's denominator is the per-pool saturation threshold
	// totalCirculation/nOpt, not total active stake. See
	// poolSizeSaturation's doc comment and ledger/rewards.
	// Resolved once for the whole page rather than per pool.
	totalCirculation, err := a.totalCirculation(txn.Metadata())
	if err != nil {
		return nil, 0, fmt.Errorf("get total circulation: %w", err)
	}

	pools, err := db.GetPools(ctx, poolHashes, txn)
	if err != nil {
		return nil, 0, fmt.Errorf("get pools: %w", err)
	}
	poolsByHash := make(map[string]*models.Pool, len(pools))
	for i := range pools {
		pool := &pools[i]
		poolsByHash[string(pool.PoolKeyHash)] = pool
	}

	// blocks_minted (lifetime): one query across the requested page,
	// keyed by pool, exactly like CountPoolBlocksInSlotRange is already
	// used for pool detail (adapter_pool_detail.go) -- not a per-pool
	// query. On a Mithril-bootstrapped node it is a lower bound: it adds the
	// snapshot's counts for the anchor's epoch and the one before, and epochs
	// older than those were never held; see DATABASE.md.
	blocksMintedByPool, err := database.CountPoolBlocksLifetime(
		db.Metadata(), txn.Metadata(), poolHashes, noSlotUpperBound,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("count lifetime blocks for pools: %w", err)
	}

	// Off-chain metadata: one batched query across the requested pools'
	// registered metadata URL (GetOffchainMetadataBatch), instead of one
	// GetOffchainMetadata call per pool.
	metadataURLs := make([]string, 0, len(pools))
	for i := range pools {
		if len(pools[i].Registration) > 0 &&
			pools[i].Registration[0].MetadataUrl != "" {
			metadataURLs = append(
				metadataURLs, pools[i].Registration[0].MetadataUrl,
			)
		}
	}
	metadataDocs, err := db.Metadata().GetOffchainMetadataBatch(
		models.OffchainMetadataSourcePool, metadataURLs, txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get off-chain metadata for pools: %w", err)
	}
	metadataDocsByKey := make(
		map[string]*models.OffchainMetadata, len(metadataDocs),
	)
	for i := range metadataDocs {
		key := poolExtendedMetadataKey(
			metadataDocs[i].URL, metadataDocs[i].Hash,
		)
		metadataDocsByKey[key] = &metadataDocs[i]
	}

	ret := make([]PoolExtendedInfo, 0, len(poolKeyHashes))
	for _, poolKeyHash := range poolKeyHashes {
		pool, ok := poolsByHash[string(poolKeyHash)]
		if !ok {
			return nil, 0, fmt.Errorf(
				"get pool %x: %w",
				poolKeyHash,
				models.ErrPoolNotFound,
			)
		}
		poolKeyHash, err := lcommon.NewBlake2b224Checked(pool.PoolKeyHash)
		if err != nil {
			return nil, 0, fmt.Errorf("pool key hash: %w", err)
		}
		poolID := lcommon.PoolId(poolKeyHash)
		poolHex := hex.EncodeToString(pool.PoolKeyHash)

		marginCost := 0.0
		if pool.Margin != nil && pool.Margin.Rat != nil {
			marginCost, _ = pool.Margin.Float64()
		}

		liveStake := liveStakeByPool[string(pool.PoolKeyHash)]
		activeStake := activeStakeByPool[poolHex]
		// pool_list_extended only needs live_saturation, which
		// poolSizeSaturation derives from liveStake, totalCirculation
		// and nOpt; the live-size/active-size outputs (and the
		// totalLiveStake/totalActiveStake inputs they need) are
		// pool-detail-only fields, so totalLiveStake is passed as 0
		// rather than paying for another network-wide live-stake query
		// just to compute values this endpoint discards.
		_, _, liveSaturation := poolSizeSaturation(
			liveStake, activeStake, 0, totalActiveStake,
			totalCirculation, protocolParams.NOpt,
		)

		var metadataURL string
		var metadataHash []byte
		if len(pool.Registration) > 0 {
			metadataURL = pool.Registration[0].MetadataUrl
			metadataHash = pool.Registration[0].MetadataHash
		}
		var doc *models.OffchainMetadata
		if metadataURL != "" {
			key := poolExtendedMetadataKey(metadataURL, metadataHash)
			doc = metadataDocsByKey[key]
		}

		ret = append(ret, PoolExtendedInfo{
			PoolID:         poolID.String(),
			Hex:            poolHex,
			ActiveStake:    strconv.FormatUint(activeStake, 10),
			LiveStake:      strconv.FormatUint(liveStake, 10),
			BlocksMinted:   blocksMintedByPool[string(pool.PoolKeyHash)],
			LiveSaturation: liveSaturation,
			DeclaredPledge: strconv.FormatUint(uint64(pool.Pledge), 10),
			MarginCost:     marginCost,
			FixedCost:      strconv.FormatUint(uint64(pool.Cost), 10),
			Metadata: buildPoolExtendedMetadata(
				metadataURL, metadataHash, doc,
			),
		})
	}

	return ret, total, nil
}

// Account returns stake-account information for the
// requested stake address.
func (a *NodeAdapter) Account(
	ctx context.Context,
	stakeAddress string,
) (AccountInfo, error) {
	stakeAddr, credentialTag, stakeKey, err := a.parseStakeAddress(
		stakeAddress,
	)
	if err != nil {
		return AccountInfo{}, err
	}

	db := a.db()
	var account *models.Account
	var pendingReward uint64
	readTxn := db.Transaction(ctx, false)
	var controlledAmount uint64
	var sums models.AccountSums
	var lastRegistration []models.AccountRegistrationHistoryRow
	if err := readTxn.Do(func(txn *database.Txn) error {
		var err error
		account, err = a.accountByCredential(
			ctx,
			credentialTag,
			stakeKey,
			txn,
		)
		if err != nil {
			return err
		}
		pendingReward, err = ledger.PendingRewardCreditIn(
			db, txn, credentialTag, stakeKey,
		)
		if err != nil {
			return err
		}
		controlledAmount, err = db.GetControlledAmountByCredential(
			ctx, credentialTag, stakeKey, txn,
		)
		if err != nil {
			return fmt.Errorf("get controlled amount: %w", err)
		}
		sums, err = db.GetAccountSumsByCredential(
			ctx, credentialTag, stakeKey, txn,
		)
		if err != nil {
			return fmt.Errorf("get account sums: %w", err)
		}
		lastRegistration, err = db.GetAccountRegistrationHistoryByCredential(
			ctx, credentialTag, stakeKey, 1, 0, PaginationOrderDesc, txn,
		)
		if err != nil {
			return fmt.Errorf("get last account registration: %w", err)
		}
		return nil
	}); err != nil {
		return AccountInfo{}, err
	}
	if account == nil {
		// A stake address seen on chain but never registered: Blockfrost
		// reports its UTxO stake with no registration, delegation or
		// rewards.
		account = &models.Account{}
	}
	// Per Blockfrost OpenAPI (>=0.1.85), `active` is the delegation
	// state (the account is registered and currently delegated to a
	// pool), while `registered` is the registration state on its own.
	// account.Active is Dingo's registration flag, so it backs
	// `registered`; `active` additionally requires a pool delegation.
	delegating := account.Active && len(account.Pool) > 0

	var poolID *string
	if delegating {
		poolKeyHash, err := lcommon.NewBlake2b224Checked(account.Pool)
		if err != nil {
			return AccountInfo{}, fmt.Errorf("delegated pool key hash: %w", err)
		}
		pool := lcommon.PoolId(poolKeyHash).String()
		poolID = &pool
	}
	// Blockfrost's active_epoch is the epoch of the account's latest stake
	// registration or deregistration certificate, whether or not the
	// account is registered now.
	var activeEpoch *int64
	if len(lastRegistration) == 0 && account.Active {
		// An account registered by genesis or carried in from an import has
		// no certificate history, so its row's slot is the best known
		// registration point.
		lastRegistration = []models.AccountRegistrationHistoryRow{
			{AddedSlot: account.AddedSlot},
		}
	}
	if len(lastRegistration) > 0 {
		slot := lastRegistration[0].AddedSlot
		epoch, err := a.ledgerState.SlotToEpoch(slot)
		if err != nil {
			return AccountInfo{}, fmt.Errorf(
				"get account active epoch for slot %d: %w",
				slot,
				err,
			)
		}
		epochID, err := uint64ToInt64(
			epoch.EpochId,
			"account active epoch",
		)
		if err != nil {
			return AccountInfo{}, err
		}
		activeEpoch = &epochID
	}

	rewardBalance, err := addCoin(uint64(account.Reward), pendingReward)
	if err != nil {
		return AccountInfo{}, fmt.Errorf("account reward balance: %w", err)
	}
	// The account's balance is its UTxO stake plus its unwithdrawn rewards,
	// as Blockfrost and the ledger's stake distribution count it.
	controlledAmount, err = addCoin(controlledAmount, rewardBalance)
	if err != nil {
		return AccountInfo{}, fmt.Errorf("account controlled amount: %w", err)
	}
	// The reward balance moves only by credits and withdrawals, and the
	// ledger refuses to deregister an account holding a balance, so every
	// credit ever made is either withdrawn or still held. MIR credits are
	// included: Blockfrost's rewards_sum counts instant rewards too, even
	// though reserves_sum and treasury_sum also report them.
	rewardsSum, err := addCoin(sums.WithdrawalsSum, rewardBalance)
	if err != nil {
		return AccountInfo{}, fmt.Errorf("account rewards sum: %w", err)
	}
	return AccountInfo{
		StakeAddress:       stakeAddr.String(),
		Active:             delegating,
		ActiveEpoch:        activeEpoch,
		ControlledAmount:   strconv.FormatUint(controlledAmount, 10),
		RewardsSum:         strconv.FormatUint(rewardsSum, 10),
		WithdrawalsSum:     strconv.FormatUint(sums.WithdrawalsSum, 10),
		ReservesSum:        signedSumText(sums.ReservesSum),
		TreasurySum:        signedSumText(sums.TreasurySum),
		WithdrawableAmount: strconv.FormatUint(rewardBalance, 10),
		PoolID:             poolID,
		DrepID:             accountDrepID(account.Drep, account.DrepType),
		Registered:         account.Active,
	}, nil
}

// signedSumText renders a signed MIR pot total. The aggregate is summed over
// delta_coin rows, so it carries a sign; a nil total is rendered as zero so a
// stake account with no MIR history reports "0" rather than an empty field.
func signedSumText(value *big.Int) string {
	if value == nil {
		return "0"
	}
	return value.String()
}

// accountDrepID renders the Bech32 DRep ID a stake account is delegated to,
// matching the Blockfrost account_content drep_id field. It returns nil when
// the account has no DRep delegation (no credential and the default key-hash
// type), distinguishing that from an explicit always-abstain/no-confidence
// delegation, which carry no credential but a non-default type.
func accountDrepID(credential []byte, drepType uint64) *string {
	if len(credential) == 0 && drepType == models.DrepTypeAddrKeyHash {
		return nil
	}
	// gouroboros renders these as drep_abstain/drep_no_confidence, which
	// Blockfrost neither returns nor accepts.
	switch drepType {
	case models.DrepTypeAlwaysAbstain:
		id := "drep_always_abstain"
		return &id
	case models.DrepTypeAlwaysNoConfidence:
		id := "drep_always_no_confidence"
		return &id
	}
	// DrepType is a small ledger enum (0-3); guard the narrowing
	// conversion so gosec is satisfied and an out-of-range value
	// degrades to "no DRep" rather than wrapping negative.
	if drepType > uint64(math.MaxInt) {
		return nil
	}
	drep := lcommon.Drep{
		Type:       int(drepType),
		Credential: credential,
	}
	id := drep.String()
	return &id
}

// AccountAssociatedAddresses returns payment addresses
// associated with the requested stake address.
func (a *NodeAdapter) AccountAssociatedAddresses(ctx context.Context,
	stakeAddress string,
	params PaginationParams,
) ([]AccountAssociatedAddressInfo, int, error) {
	stakeAddr, credentialTag, stakeKey, err := a.parseStakeAddress(
		stakeAddress,
	)
	if err != nil {
		return nil, 0, err
	}
	networkID, err := uintToUint8(
		stakeAddr.NetworkId(),
		"stake address network id",
	)
	if err != nil {
		return nil, 0, err
	}
	if _, err := a.accountByCredential(
		ctx,
		credentialTag,
		stakeKey,
		nil,
	); err != nil {
		return nil, 0, err
	}
	total, err := a.db().
		CountAddressesByCredential(ctx, credentialTag, stakeKey, nil)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count associated addresses: %w",
			err,
		)
	}
	offset := (params.Page - 1) * params.Count

	rows, err := a.db().
		GetAddressesByCredential(
			ctx,
			credentialTag,
			stakeKey,
			params.Count,
			offset,
			params.Order,
			nil,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get associated addresses: %w",
			err,
		)
	}

	ret := make(
		[]AccountAssociatedAddressInfo,
		0,
		len(rows),
	)
	for _, row := range rows {
		addressType := uint8(lcommon.AddressTypeKeyKey)
		switch {
		case row.PaymentScript && credentialTag == 1:
			addressType = lcommon.AddressTypeScriptScript
		case row.PaymentScript:
			addressType = lcommon.AddressTypeScriptKey
		case credentialTag == 1:
			addressType = lcommon.AddressTypeKeyScript
		}
		addr, err := lcommon.NewAddressFromParts(
			addressType,
			networkID,
			row.PaymentKey,
			stakeKey,
		)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"build associated address: %w",
				err,
			)
		}
		ret = append(ret, AccountAssociatedAddressInfo{
			Address: addr.String(),
		})
	}
	return ret, total, nil
}

// AccountDelegationHistory returns delegation history
// rows for the requested stake address.
func (a *NodeAdapter) AccountDelegationHistory(ctx context.Context,
	stakeAddress string,
	params PaginationParams,
) ([]AccountDelegationHistoryInfo, int, error) {
	_, credentialTag, stakeKey, err := a.parseStakeAddress(stakeAddress)
	if err != nil {
		return nil, 0, err
	}

	if _, err := a.accountByCredential(
		ctx,
		credentialTag,
		stakeKey,
		nil,
	); err != nil {
		return nil, 0, err
	}
	offset := (params.Page - 1) * params.Count
	total, err := a.db().
		CountAccountDelegationHistoryByCredential(
			ctx,
			credentialTag,
			stakeKey,
			nil,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count account delegation history: %w",
			err,
		)
	}
	if offset >= total {
		return []AccountDelegationHistoryInfo{}, total, nil
	}
	rows, err := a.db().
		GetAccountDelegationHistoryByCredential(
			ctx,
			credentialTag,
			stakeKey,
			params.Count,
			offset,
			params.Order,
			nil,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get account delegation history: %w",
			err,
		)
	}

	blockNumbers := make(map[string]uint64, len(rows))
	ret := make([]AccountDelegationHistoryInfo, 0, len(rows))
	for _, row := range rows {
		poolKeyHash, err := lcommon.NewBlake2b224Checked(row.PoolKeyHash)
		if err != nil {
			return nil, 0, fmt.Errorf("delegation pool key hash: %w", err)
		}
		amount, err := a.transactionLovelaceOutput(ctx, row.TxHash)
		if err != nil {
			return nil, 0, err
		}
		activeEpoch, err := delegationActivationEpoch(
			a.ledgerState,
			row.AddedSlot,
		)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"get activation epoch for delegation slot %d: %w",
				row.AddedSlot,
				err,
			)
		}
		txSlot, blockTime, blockHeight, err := a.accountHistoryBlockInfo(ctx,
			row.TxSlot,
			row.BlockHash,
			blockNumbers,
		)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, AccountDelegationHistoryInfo{
			ActiveEpoch: activeEpoch,
			TxHash:      hex.EncodeToString(row.TxHash),
			Amount:      amount,
			PoolID:      lcommon.PoolId(poolKeyHash).String(),
			TxSlot:      txSlot,
			BlockTime:   blockTime,
			BlockHeight: blockHeight,
		})
	}
	return ret, total, nil
}

// transactionLovelaceOutput is the lovelace a transaction's outputs carry,
// which db-sync records as tx.out_sum and Blockfrost reports as a
// delegation's amount. A transaction the store does not hold, such as one
// behind a ledger-state import, reports zero.
func (a *NodeAdapter) transactionLovelaceOutput(
	ctx context.Context,
	hash []byte,
) (string, error) {
	tx, err := a.db().GetTransactionByHash(ctx, hash, nil)
	if errors.Is(err, dbtypes.ErrHistoryExpired) {
		// The transaction's metadata named an expired block. The amount
		// is reported as zero, as for a transaction the store does not
		// hold, rather than failing the whole page.
		return "0", nil
	}
	if err != nil {
		return "", fmt.Errorf("get delegation transaction %x: %w", hash, err)
	}
	if tx == nil {
		return "0", nil
	}
	var sum uint64
	for _, output := range tx.Outputs {
		sum += uint64(output.Amount)
	}
	return strconv.FormatUint(sum, 10), nil
}

// AccountRegistrationHistory returns registration
// history rows for the requested stake address.
func (a *NodeAdapter) AccountRegistrationHistory(ctx context.Context,
	stakeAddress string,
	params PaginationParams,
) ([]AccountRegistrationHistoryInfo, int, error) {
	_, credentialTag, stakeKey, err := a.parseStakeAddress(stakeAddress)
	if err != nil {
		return nil, 0, err
	}

	if _, err := a.accountByCredential(
		ctx,
		credentialTag,
		stakeKey,
		nil,
	); err != nil {
		return nil, 0, err
	}
	offset := (params.Page - 1) * params.Count
	total, err := a.db().
		CountAccountRegistrationHistoryByCredential(
			ctx,
			credentialTag,
			stakeKey,
			nil,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count account registration history: %w",
			err,
		)
	}
	if offset >= total {
		return []AccountRegistrationHistoryInfo{}, total, nil
	}
	rows, err := a.db().
		GetAccountRegistrationHistoryByCredential(
			ctx,
			credentialTag,
			stakeKey,
			params.Count,
			offset,
			params.Order,
			nil,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get account registration history: %w",
			err,
		)
	}

	blockNumbers := make(map[string]uint64, len(rows))
	ret := make(
		[]AccountRegistrationHistoryInfo,
		0,
		len(rows),
	)
	for _, row := range rows {
		txSlot, blockTime, blockHeight, err := a.accountHistoryBlockInfo(ctx,
			row.TxSlot,
			row.BlockHash,
			blockNumbers,
		)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, AccountRegistrationHistoryInfo{
			TxHash:      hex.EncodeToString(row.TxHash),
			Action:      row.Action,
			Deposit:     accountRegistrationDeposit(row.Action, row.Deposit),
			TxSlot:      txSlot,
			BlockTime:   blockTime,
			BlockHeight: blockHeight,
		})
	}
	return ret, total, nil
}

// accountRegistrationDeposit renders a registration history row's deposit.
// Blockfrost reports null for every deregistration, including a Conway one
// that states its refund. A registration whose deposit was not recorded
// renders as "0": null on a registration row would read as a deregistration.
func accountRegistrationDeposit(action string, deposit *uint64) *string {
	if action == "deregistered" {
		return nil
	}
	var amount uint64
	if deposit != nil {
		amount = *deposit
	}
	ret := strconv.FormatUint(amount, 10)
	return &ret
}

// blockfrostRewardTypes is the allow-list of reward types dingo produces:
// reward_account_output.reward_type values (ledger/rewards.RewardType:
// RewardTypeLeader "leader", RewardTypeMember "member") and the
// "pool_deposit_refund" Blockfrost names db-sync's "refund"
// (models.RewardTypePoolDepositRefund) rows. It is a package-level var,
// built once rather than per-request.
//
// Its job is to catch the day dingo starts producing a reward_type outside
// this closed set — which would silently make the Blockfrost response
// schema-invalid otherwise. AccountRewardHistory logs a warning when a row's
// type is not in this set and still passes the lowercased value through
// rather than dropping the row.
var blockfrostRewardTypes = map[string]struct{}{
	"leader":              {},
	"member":              {},
	"pool_deposit_refund": {},
}

// AccountRewardHistory returns reward history rows for
// the requested stake address.
func (a *NodeAdapter) AccountRewardHistory(ctx context.Context,
	stakeAddress string,
	params PaginationParams,
) ([]AccountRewardHistoryInfo, int, error) {
	_, credentialTag, stakeKey, err := a.parseStakeAddress(stakeAddress)
	if err != nil {
		return nil, 0, err
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()

	if _, err := a.accountByCredential(
		ctx,
		credentialTag,
		stakeKey,
		txn,
	); err != nil {
		return nil, 0, err
	}
	offset := (params.Page - 1) * params.Count
	// count and rows share the read txn opened above so an epoch boundary
	// landing between the two queries cannot change total relative to the
	// page: with two independent nil-txn reads, a client paging through
	// history at a boundary could see a row twice or miss one.
	total, err := db.CountRewardAccountOutputsByCredential(
		ctx,
		credentialTag,
		stakeKey,
		txn,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count account reward history: %w",
			err,
		)
	}
	if offset >= total {
		return []AccountRewardHistoryInfo{}, total, nil
	}
	rows, err := db.GetRewardAccountOutputsByCredential(
		ctx,
		credentialTag,
		stakeKey,
		params.Count,
		offset,
		params.Order,
		txn,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get account reward history: %w",
			err,
		)
	}
	ret := make([]AccountRewardHistoryInfo, 0, len(rows))
	for _, row := range rows {
		// row.Epoch is the snapshot epoch (StakeRewardEpochsForNewEpoch's
		// "snapshot" = newEpoch-3 in ledger/epochengine/reward_calculation.go, which is
		// what rewardAccountOutputs persists into this column), not the
		// earned epoch Blockfrost reports. Rewards computed from that
		// snapshot are credited at the boundary into newEpoch, i.e. they
		// become spendable in newEpoch = snapshot+3. cardano-db-sync, which
		// backs this endpoint on Blockfrost, models
		// spendable_epoch = earned_epoch + 2, so earned_epoch = newEpoch-2 =
		// snapshot+1 (the "performance" epoch in the same struct). Adding 1
		// cannot underflow: row.Epoch is a uint64 and this is addition, so a
		// stored epoch of 0 (or any value) yields a valid earned epoch.
		earnedEpoch := row.Epoch + 1
		rewardType := strings.ToLower(row.RewardType)
		// db-sync records a pool deposit refund as earned and spendable in
		// the retirement epoch, which is the refund row's Epoch.
		if row.RewardType == models.RewardTypePoolDepositRefund {
			earnedEpoch = row.Epoch
			rewardType = "pool_deposit_refund"
		}
		epoch, err := uint64ToInt32(earnedEpoch, "reward epoch")
		if err != nil {
			return nil, 0, err
		}
		if _, ok := blockfrostRewardTypes[rewardType]; !ok {
			slog.Warn(
				"account reward history: reward_type outside the Blockfrost account_reward_content enum",
				"reward_type",
				row.RewardType,
				"credential_tag",
				credentialTag,
			)
		}
		poolKeyHash, err := lcommon.NewBlake2b224Checked(row.PoolKeyHash)
		if err != nil {
			return nil, 0, fmt.Errorf("reward pool key hash: %w", err)
		}
		ret = append(ret, AccountRewardHistoryInfo{
			Epoch:  epoch,
			Amount: strconv.FormatUint(uint64(row.Amount), 10),
			PoolID: lcommon.PoolId(poolKeyHash).String(),
			Type:   rewardType,
		})
	}
	return ret, total, nil
}

// blockSlotLeader names the issuer of a block as db-sync records it. A Byron
// block is named after the genesis key that issued it (byronSlotLeader) and
// an epoch boundary block, which no key issued, by a fixed name. A block
// issued by a Shelley genesis delegate rather than a pool is named
// "ShelleyGenesis-" and the first 16 hex characters of the delegate's key
// hash. Only the eras with a decentralisation parameter, Shelley through
// Alonzo, let genesis delegates issue blocks; Babbage removed it, so later
// blocks skip the delegate lookup.
func (a *NodeAdapter) blockSlotLeader(
	block models.Block,
	decoded gledger.Block,
	delegates map[uint64][]lcommon.Blake2b224,
) (string, error) {
	switch b := decoded.(type) {
	case *byron.ByronEpochBoundaryBlock:
		return epochBoundarySlotLeader, nil
	case *byron.ByronMainBlock:
		if b.BlockHeader != nil {
			return byronSlotLeader(b.BlockHeader.ConsensusData.PubKey), nil
		}
	}
	issuer := decoded.IssuerVkey()
	if !genesisDelegateEra(block.Type) || a.ledgerState == nil {
		return blockIssuer(issuer), nil
	}
	active, ok := delegates[block.Slot]
	if !ok {
		bySlot, err := a.genesisDelegates([]uint64{block.Slot})
		if err != nil {
			return "", err
		}
		active = bySlot[block.Slot]
	}
	return slotLeaderName(issuer, active), nil
}

// epochBoundarySlotLeader is the slot_leader db-sync gives a Byron epoch
// boundary block, which no key issued.
const epochBoundarySlotLeader = "Epoch boundary slot leader"

// byronSlotLeader names a Byron block's issuer as db-sync does: the genesis
// key the header names, as "ByronGenesis-" and the first eight bytes of the
// Blake2b-256 hash of that extended key's 32-byte public key.
func byronSlotLeader(genesisKey []byte) string {
	if len(genesisKey) < ed25519.PublicKeySize {
		return ""
	}
	hash := lcommon.Blake2b256Hash(genesisKey[:ed25519.PublicKeySize])
	return "ByronGenesis-" + hex.EncodeToString(hash[:8])
}

// genesisDelegateEra reports whether blocks of the type can be issued by a
// genesis delegate: only the eras with a decentralisation parameter.
func genesisDelegateEra(blockType uint) bool {
	switch blockType {
	case gledger.BlockTypeShelley, gledger.BlockTypeAllegra,
		gledger.BlockTypeMary, gledger.BlockTypeAlonzo:
		return true
	}
	return false
}

// genesisDelegates resolves the genesis delegate keys active at each slot.
func (a *NodeAdapter) genesisDelegates(
	slots []uint64,
) (map[uint64][]lcommon.Blake2b224, error) {
	if a.ledgerState == nil || len(slots) == 0 {
		return nil, nil
	}
	delegates, err := a.ledgerState.GenesisDelegateKeyHashesForSlots(slots)
	if err != nil {
		return nil, fmt.Errorf("get genesis delegates: %w", err)
	}
	return delegates, nil
}

func slotLeaderName(
	issuer lcommon.IssuerVkey,
	genesisDelegates []lcommon.Blake2b224,
) string {
	hash := issuer.Hash()
	if slices.Contains(genesisDelegates, hash) {
		return "ShelleyGenesis-" + hash.String()[:16]
	}
	return blockIssuer(issuer)
}

// transactionSize is the size the ledger charges fees by, which db-sync and
// so Blockfrost report: the serialised transaction without its phase-2
// validity flag (toCBORForSizeComputation in the Alonzo ledger). A
// four-element transaction carries the flag as one CBOR simple value, and
// dropping it leaves the array header the same length.
func transactionSize(txCbor []byte) int {
	if n, _, indefinite := cbor.ArrayInfo(txCbor); n == 4 && !indefinite {
		return len(txCbor) - 1
	}
	return len(txCbor)
}

// transactionUtxoCount counts the inputs and outputs db-sync records for a
// transaction, which Blockfrost reports as utxo_count. Reference inputs are
// never among them. A phase-2 invalid transaction consumes its collateral and
// produces only its collateral return.
func transactionUtxoCount(tx *models.Transaction) int {
	if !tx.Valid {
		count := len(tx.Collateral)
		if tx.CollateralReturn != nil {
			count++
		}
		return count
	}
	return len(tx.Inputs) + len(tx.Outputs)
}

func blockIssuer(issuer lcommon.IssuerVkey) string {
	if bytes.Equal(issuer[:], make([]byte, len(issuer))) {
		return ""
	}
	return issuer.PoolId()
}

// stakeCredentialKeyLen is the length of a stake verification key, which a
// "stake_vk" identifier carries in place of its hash.
const stakeCredentialKeyLen = 32

// parseStakeAddress parses an account identifier as Blockfrost's
// validateStakeCred does: a stake address, or a bare stake credential in
// "stake_vkh" (key hash), "script" (script hash) or "stake_vk" (verification
// key) bech32 form, which names this network's stake address for it.
func (a *NodeAdapter) parseStakeAddress(
	stakeAddress string,
) (lcommon.Address, uint8, []byte, error) {
	addr, tag, key, err := a.decodeStakeAddress(stakeAddress)
	if err != nil || addr.NetworkId() != uint(a.networkID()) {
		return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
	}
	return addr, tag, key, nil
}

func (a *NodeAdapter) decodeStakeAddress(
	stakeAddress string,
) (lcommon.Address, uint8, []byte, error) {
	hrp, data, err := bech32.Decode(stakeAddress)
	if err != nil {
		return parseStakeAddress(stakeAddress)
	}
	var addrType uint8
	switch strings.ToLower(hrp) {
	case "stake_vkh", "stake_vk":
		addrType = lcommon.AddressTypeNoneKey
	case "script":
		addrType = lcommon.AddressTypeNoneScript
	default:
		return parseStakeAddress(stakeAddress)
	}
	payload, err := bech32.ConvertBits(data, 5, 8, false)
	if err != nil {
		return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
	}
	if strings.ToLower(hrp) == "stake_vk" {
		if len(payload) != stakeCredentialKeyLen {
			return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
		}
		payload = lcommon.Blake2b224Hash(payload).Bytes()
	}
	if len(payload) != lcommon.AddressHashSize {
		return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
	}
	addr, err := lcommon.NewAddressFromParts(
		addrType,
		a.networkID(),
		nil,
		payload,
	)
	if err != nil {
		return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
	}
	return parseStakeAddress(addr.String())
}

func parseStakeAddress(
	stakeAddress string,
) (lcommon.Address, uint8, []byte, error) {
	addr, err := lcommon.NewAddress(stakeAddress)
	if err != nil {
		return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
	}
	zeroHash := lcommon.NewBlake2b224(nil)
	if addr.PaymentKeyHash() != zeroHash ||
		addr.StakeKeyHash() == zeroHash {
		return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
	}
	var credentialTag uint8
	switch addr.StakingPayload().(type) {
	case lcommon.AddressPayloadKeyHash:
		credentialTag = 0
	case lcommon.AddressPayloadScriptHash:
		credentialTag = 1
	default:
		return lcommon.Address{}, 0, nil, ErrInvalidStakeAddress
	}
	stakeKey := addr.StakeKeyHash().Bytes()
	return addr, credentialTag, stakeKey, nil
}

func blockHashString(hash []byte) string {
	if len(hash) == 0 || isZeroHash(hash) {
		return ""
	}
	return hex.EncodeToString(hash)
}

func isZeroHash(hash []byte) bool {
	return bytes.Equal(hash, make([]byte, len(hash)))
}

func ratToFloat64(r *cbor.Rat) float64 {
	if r == nil || r.Denom().Sign() == 0 {
		return 0
	}
	f, _ := r.Float64()
	return f
}

func exUnitsMemString(exUnits lcommon.ExUnits) string {
	if exUnits.Memory <= 0 {
		return "0"
	}
	return strconv.FormatInt(exUnits.Memory, 10)
}

func exUnitsStepsString(exUnits lcommon.ExUnits) string {
	if exUnits.Steps <= 0 {
		return "0"
	}
	return strconv.FormatInt(exUnits.Steps, 10)
}

// Blockfrost uses a flattened protocol-parameter view, while Dingo keeps
// era-specific native types. Map directly from the native ledger type here
// instead of routing through the UTxO RPC representation first.
func protocolParamsInfoFromNative(
	pparams lcommon.ProtocolParameters,
	epoch uint64,
) (ProtocolParamsInfo, error) {
	info := ProtocolParamsInfo{
		Epoch:       epoch,
		KeyDeposit:  "0",
		PoolDeposit: "0",
		MinPoolCost: "0",
		MinUtxo:     "0",
	}
	switch pp := pparams.(type) {
	case *shelley.ShelleyProtocolParameters:
		fillBasePParamsInfo(&info, pp.MinFeeA, pp.MinFeeB, pp.MaxBlockBodySize, pp.MaxTxSize, pp.MaxBlockHeaderSize, pp.KeyDeposit, pp.PoolDeposit, pp.MaxEpoch, pp.NOpt, pp.A0, pp.Rho, pp.Tau, pp.ProtocolMajor, pp.ProtocolMinor)
		fillTPraosPParamsInfo(&info, pp.Decentralization, pp.ExtraEntropy)
		info.MinPoolCost = strconv.FormatUint(pp.MinPoolCost, 10)
		info.MinUtxo = strconv.FormatUint(uint64(pp.MinUtxoValue), 10)
	case *mary.MaryProtocolParameters:
		fillBasePParamsInfo(&info, pp.MinFeeA, pp.MinFeeB, pp.MaxBlockBodySize, pp.MaxTxSize, pp.MaxBlockHeaderSize, pp.KeyDeposit, pp.PoolDeposit, pp.MaxEpoch, pp.NOpt, pp.A0, pp.Rho, pp.Tau, pp.ProtocolMajor, pp.ProtocolMinor)
		fillTPraosPParamsInfo(&info, pp.Decentralization, pp.ExtraEntropy)
		info.MinPoolCost = strconv.FormatUint(pp.MinPoolCost, 10)
		info.MinUtxo = strconv.FormatUint(uint64(pp.MinUtxoValue), 10)
	case *alonzo.AlonzoProtocolParameters:
		fillBasePParamsInfo(&info, pp.MinFeeA, pp.MinFeeB, pp.MaxBlockBodySize, pp.MaxTxSize, pp.MaxBlockHeaderSize, pp.KeyDeposit, pp.PoolDeposit, pp.MaxEpoch, pp.NOpt, pp.A0, pp.Rho, pp.Tau, pp.ProtocolMajor, pp.ProtocolMinor)
		fillTPraosPParamsInfo(&info, pp.Decentralization, pp.ExtraEntropy)
		fillAlonzoPParamsInfo(&info, pp.MinPoolCost, pp.AdaPerUtxoByte, pp.ExecutionCosts, pp.MaxTxExUnits, pp.MaxBlockExUnits, pp.MaxValueSize, pp.CollateralPercentage, pp.MaxCollateralInputs, pp.CostModels)
	case *babbage.BabbageProtocolParameters:
		fillBasePParamsInfo(&info, pp.MinFeeA, pp.MinFeeB, pp.MaxBlockBodySize, pp.MaxTxSize, pp.MaxBlockHeaderSize, pp.KeyDeposit, pp.PoolDeposit, pp.MaxEpoch, pp.NOpt, pp.A0, pp.Rho, pp.Tau, pp.ProtocolMajor, pp.ProtocolMinor)
		fillAlonzoPParamsInfo(&info, pp.MinPoolCost, pp.AdaPerUtxoByte, pp.ExecutionCosts, pp.MaxTxExUnits, pp.MaxBlockExUnits, pp.MaxValueSize, pp.CollateralPercentage, pp.MaxCollateralInputs, pp.CostModels)
	case *conway.ConwayProtocolParameters:
		fillBasePParamsInfo(&info, pp.MinFeeA, pp.MinFeeB, pp.MaxBlockBodySize, pp.MaxTxSize, pp.MaxBlockHeaderSize, pp.KeyDeposit, pp.PoolDeposit, pp.MaxEpoch, pp.NOpt, pp.A0, pp.Rho, pp.Tau, pp.ProtocolVersion.Major, pp.ProtocolVersion.Minor)
		fillAlonzoPParamsInfo(&info, pp.MinPoolCost, pp.AdaPerUtxoByte, pp.ExecutionCosts, pp.MaxTxExUnits, pp.MaxBlockExUnits, pp.MaxValueSize, pp.CollateralPercentage, pp.MaxCollateralInputs, pp.CostModels)
		fillConwayPParamsInfo(&info, pp)
	case *dijkstra.DijkstraProtocolParameters:
		// Blockfrost's epoch parameters carry no Dijkstra-only field, so the
		// embedded Conway parameters (with every cost model) are the view.
		return protocolParamsInfoFromNative(
			&pp.ConwayProtocolParameters,
			epoch,
		)
	default:
		return ProtocolParamsInfo{}, fmt.Errorf(
			"unsupported protocol parameters type: %T",
			pparams,
		)
	}
	return info, nil
}

func fillBasePParamsInfo(
	info *ProtocolParamsInfo,
	minFeeA uint,
	minFeeB uint,
	maxBlockBodySize uint,
	maxTxSize uint,
	maxBlockHeaderSize uint,
	keyDeposit uint,
	poolDeposit uint,
	maxEpoch uint,
	nOpt uint,
	a0 *cbor.Rat,
	rho *cbor.Rat,
	tau *cbor.Rat,
	protocolMajor uint,
	protocolMinor uint,
) {
	// These fields are shared across the Shelley-family protocol parameter
	// types, so they can be filled uniformly regardless of era.
	info.MinFeeA = uintToInt(minFeeA)
	info.MinFeeB = uintToInt(minFeeB)
	info.MaxBlockSize = uintToInt(maxBlockBodySize)
	info.MaxTxSize = uintToInt(maxTxSize)
	info.MaxBlockHeaderSize = uintToInt(maxBlockHeaderSize)
	info.KeyDeposit = strconv.FormatUint(uint64(keyDeposit), 10)
	info.PoolDeposit = strconv.FormatUint(uint64(poolDeposit), 10)
	info.EMax = uintToInt(maxEpoch)
	info.NOpt = uintToInt(nOpt)
	info.A0 = ratToFloat64(a0)
	info.Rho = ratToFloat64(rho)
	info.Tau = ratToFloat64(tau)
	info.ProtocolMajorVer = uintToInt(protocolMajor)
	info.ProtocolMinorVer = uintToInt(protocolMinor)
}

func fillAlonzoPParamsInfo(
	info *ProtocolParamsInfo,
	minPoolCost uint64,
	coinsPerUtxoUnit uint64,
	executionCosts lcommon.ExUnitPrice,
	maxTxExUnits lcommon.ExUnits,
	maxBlockExUnits lcommon.ExUnits,
	maxValueSize uint,
	collateralPercentage uint,
	maxCollateralInputs uint,
	costModels map[uint][]int64,
) {
	// Execution pricing, ex-units, collateral, and coins-per-UTxO sizing only
	info.MinPoolCost = strconv.FormatUint(minPoolCost, 10)
	// Alonzo stores the protocol's per-word value while Babbage and later
	// store the per-byte value. Blockfrost uses one era-neutral field for
	// both, so preserve the native unit instead of relabelling it here.
	coinsPerUtxo := strconv.FormatUint(coinsPerUtxoUnit, 10)
	info.CoinsPerUtxoSize = &coinsPerUtxo
	// Blockfrost reports min_utxo as COALESCE(coins_per_utxo_size,
	// min_utxo_value), so from Alonzo on it is the coins-per-UTxO value and
	// the retained genesis minUTxOValue is never shown.
	info.MinUtxo = coinsPerUtxo
	priceMem := ratToFloat64(executionCosts.MemPrice)
	info.PriceMem = &priceMem
	priceStep := ratToFloat64(executionCosts.StepPrice)
	info.PriceStep = &priceStep
	maxTxExMem := exUnitsMemString(maxTxExUnits)
	info.MaxTxExMem = &maxTxExMem
	maxTxExSteps := exUnitsStepsString(maxTxExUnits)
	info.MaxTxExSteps = &maxTxExSteps
	maxBlockExMem := exUnitsMemString(maxBlockExUnits)
	info.MaxBlockExMem = &maxBlockExMem
	maxBlockExSteps := exUnitsStepsString(maxBlockExUnits)
	info.MaxBlockExSteps = &maxBlockExSteps
	maxValSize := strconv.FormatUint(uint64(maxValueSize), 10)
	info.MaxValSize = &maxValSize
	collateralPercent := uintToInt(collateralPercentage)
	info.CollateralPercent = &collateralPercent
	maxCollInputs := uintToInt(maxCollateralInputs)
	info.MaxCollateralInputs = &maxCollInputs
	info.CostModels = costModelsNamed(costModels)
	info.CostModelsRaw = costModelsRaw(costModels)
}

// fillTPraosPParamsInfo maps the decentralisation parameter and extraEntropy,
// which exist only through Alonzo. Babbage removed both, so later eras keep
// d at 0 and extra_entropy null, as Blockfrost reports them.
func fillTPraosPParamsInfo(
	info *ProtocolParamsInfo,
	decentralization *cbor.Rat,
	extraEntropy lcommon.Nonce,
) {
	info.DecentralisationParam = ratToFloat64(decentralization)
	if extraEntropy.Type == lcommon.NonceTypeNonce {
		entropy := hex.EncodeToString(extraEntropy.Value[:])
		info.ExtraEntropy = &entropy
	}
}

// fillConwayPParamsInfo maps Conway-era governance and reference-script
// parameters from the native ledger type. These fields are absent in
// pre-Conway eras and therefore left nil there.
func fillConwayPParamsInfo(
	info *ProtocolParamsInfo,
	pp *conway.ConwayProtocolParameters,
) {
	pvt := pp.PoolVotingThresholds
	dvt := pp.DRepVotingThresholds
	info.PvtMotionNoConfidence = ratValuePtr(pvt.MotionNoConfidence)
	info.PvtCommitteeNormal = ratValuePtr(pvt.CommitteeNormal)
	info.PvtCommitteeNoConfidence = ratValuePtr(pvt.CommitteeNoConfidence)
	info.PvtHardForkInitiation = ratValuePtr(pvt.HardForkInitiation)
	info.PvtPPSecurityGroup = ratValuePtr(pvt.PpSecurityGroup)
	info.DvtMotionNoConfidence = ratValuePtr(dvt.MotionNoConfidence)
	info.DvtCommitteeNormal = ratValuePtr(dvt.CommitteeNormal)
	info.DvtCommitteeNoConfidence = ratValuePtr(dvt.CommitteeNoConfidence)
	info.DvtUpdateToConstitution = ratValuePtr(dvt.UpdateToConstitution)
	info.DvtHardForkInitiation = ratValuePtr(dvt.HardForkInitiation)
	info.DvtPPNetworkGroup = ratValuePtr(dvt.PpNetworkGroup)
	info.DvtPPEconomicGroup = ratValuePtr(dvt.PpEconomicGroup)
	info.DvtPPTechnicalGroup = ratValuePtr(dvt.PpTechnicalGroup)
	info.DvtPPGovGroup = ratValuePtr(dvt.PpGovGroup)
	info.DvtTreasuryWithdrawal = ratValuePtr(dvt.TreasuryWithdrawal)
	committeeMinSize := strconv.FormatUint(uint64(pp.MinCommitteeSize), 10)
	info.CommitteeMinSize = &committeeMinSize
	committeeMaxTermLength := strconv.FormatUint(pp.CommitteeTermLimit, 10)
	info.CommitteeMaxTermLength = &committeeMaxTermLength
	govActionLifetime := strconv.FormatUint(pp.GovActionValidityPeriod, 10)
	info.GovActionLifetime = &govActionLifetime
	govActionDeposit := strconv.FormatUint(pp.GovActionDeposit, 10)
	info.GovActionDeposit = &govActionDeposit
	drepDeposit := strconv.FormatUint(pp.DRepDeposit, 10)
	info.DRepDeposit = &drepDeposit
	drepActivity := strconv.FormatUint(pp.DRepInactivityPeriod, 10)
	info.DRepActivity = &drepActivity
	info.MinFeeRefScriptCostPerByte = ratPointerPtr(
		pp.MinFeeRefScriptCostPerByte,
	)
}

// ratValuePtr converts a value cbor.Rat into a *float64 for JSON output. A
// zero-value Rat (nil inner big.Rat) yields a zero threshold rather than
// panicking.
func ratValuePtr(r cbor.Rat) *float64 {
	if r.Rat == nil {
		return new(float64)
	}
	f := ratToFloat64(&r)
	return &f
}

// ratPointerPtr converts an optional *cbor.Rat into a *float64, preserving
// nil so an absent parameter serializes as JSON null.
func ratPointerPtr(r *cbor.Rat) *float64 {
	if r == nil {
		return nil
	}
	f := ratToFloat64(r)
	return &f
}

// costModelsRaw renders cost models keyed by Plutus version name with raw
// integer arrays, matching the Blockfrost cost_models_raw field. It returns
// nil when the era carries no cost models.
func costModelsRaw(models map[uint][]int64) *any {
	if len(models) == 0 {
		return nil
	}
	out := make(map[string][]int64, len(models))
	for version, model := range models {
		out[plutusVersionName(version)] = model
	}
	var result any = out
	return &result
}

// costModelsNamed renders cost models keyed by Plutus version name, each a
// map from parameter name to value, matching the Blockfrost cost_models
// field. The ledger stores a model as a bare list whose order is the Plutus
// ParamName enumeration of that language, so the names come from the same
// tables the evaluator uses. A value past the end of a table, which only a
// newer protocol could add, is keyed by its list index so it is not lost. It
// returns nil when the era carries no cost models.
func costModelsNamed(models map[uint][]int64) *any {
	if len(models) == 0 {
		return nil
	}
	out := make(map[string]namedCostModel, len(models))
	for version, model := range models {
		out[plutusVersionName(version)] = namedCostModel{
			names:  costModelParamNames(version),
			values: model,
		}
	}
	var result any = out
	return &result
}

// namedCostModel is one language's cost model as a JSON object whose keys
// keep the list order. A Go map would be encoded with sorted keys, and
// clients that rebuild the list from the key order, as PyCardano does for
// PlutusV2 and later when hashing script data, would get a different list.
type namedCostModel struct {
	names  []string
	values []int64
}

func (m namedCostModel) MarshalJSON() ([]byte, error) {
	buf := make([]byte, 0, len(m.values)*48)
	buf = append(buf, '{')
	for i, value := range m.values {
		if i > 0 {
			buf = append(buf, ',')
		}
		name := strconv.Itoa(i)
		if i < len(m.names) {
			name = m.names[i]
		}
		key, err := json.Marshal(name)
		if err != nil {
			return nil, err
		}
		buf = append(buf, key...)
		buf = append(buf, ':')
		buf = strconv.AppendInt(buf, value, 10)
	}
	buf = append(buf, '}')
	return buf, nil
}

func costModelParamNames(version uint) []string {
	switch version {
	case 0:
		return lang.CostModelParamNamesV1
	case 1:
		return lang.CostModelParamNamesV2
	case 2:
		return lang.CostModelParamNamesV3
	case 3:
		return lang.CostModelParamNamesV4
	default:
		return nil
	}
}

func plutusVersionName(version uint) string {
	switch version {
	case 0:
		return "PlutusV1"
	case 1:
		return "PlutusV2"
	case 2:
		return "PlutusV3"
	default:
		return "PlutusV" + strconv.FormatUint(uint64(version)+1, 10)
	}
}

func uintToInt(v uint) int {
	if uint64(v) > math.MaxInt {
		return math.MaxInt
	}
	return int(v)
}

// AddressUTXOs returns paginated current UTxOs for the
// requested address.
// paymentCredAddress decodes a bare payment credential in CIP-5
// "addr_vkh"/"script" bech32 form to a synthetic enterprise address, and
// reports false for any other input.
func paymentCredAddress(address string) (lcommon.Address, bool, error) {
	// Input that is not bech32 is not a credential; the caller parses it as
	// an address instead.
	if hrp, data, err := bech32.Decode(address); err == nil {
		var addrType uint8
		switch strings.ToLower(hrp) {
		case "addr_vkh":
			addrType = lcommon.AddressTypeKeyNone
		case "script":
			addrType = lcommon.AddressTypeScriptNone
		default:
			return lcommon.Address{}, false, nil
		}
		payload, err := bech32.ConvertBits(data, 5, 8, false)
		if err != nil {
			return lcommon.Address{}, true, fmt.Errorf(
				"decode payment credential payload: %w",
				err,
			)
		}
		// The network id only affects the synthetic address's textual
		// form, which is never used; queries match on the credential.
		addr, err := lcommon.NewAddressFromParts(
			addrType,
			lcommon.AddressNetworkTestnet,
			payload,
			nil,
		)
		return addr, true, err
	}
	return lcommon.Address{}, false, nil
}

// parseAddressOrPaymentCred parses a full address, or a bare payment
// credential in CIP-5 "addr_vkh"/"script" bech32 form as accepted by the
// Blockfrost address endpoints. A payment credential maps to a synthetic
// enterprise address so UTxO queries aggregate across every address sharing
// that credential, mirroring Blockfrost's paymentCred behavior; the second
// return value reports that form so callers can adjust semantics.
func parseAddressOrPaymentCred(
	address string,
) (lcommon.Address, bool, error) {
	if addr, ok, err := paymentCredAddress(address); ok || err != nil {
		return addr, ok, err
	}
	addr, err := lcommon.NewAddress(address)
	if err != nil {
		return lcommon.Address{}, false, fmt.Errorf(
			"address does not round-trip: %w",
			err,
		)
	}
	// NewAddress falls back to base58 and accepts arbitrary bytes without
	// structural validation, so require the parsed address to round-trip
	// back to the input to reject malformed input like "addr1stonks".
	if addr.String() != address {
		return lcommon.Address{}, false, fmt.Errorf(
			"address does not round-trip: %w",
			ErrInvalidAddress,
		)
	}
	// Reject inputs without a payment part (e.g. stake addresses), which
	// the Blockfrost address endpoints treat as malformed.
	if addr.PaymentKeyHash() == lcommon.NewBlake2b224(nil) {
		return lcommon.Address{}, false, fmt.Errorf(
			"address has no payment part: %w",
			ErrInvalidAddress,
		)
	}
	return addr, false, nil
}

// exactAddressCandidates returns the coarse credential pattern that selects
// every output which can carry addr, or false when addr has neither a payment
// nor a stake credential to narrow by.
func exactAddressCandidates(
	addr lcommon.Address,
) (models.UtxoAddressPattern, bool) {
	var pattern models.UtxoAddressPattern
	zero := lcommon.NewBlake2b224(nil)
	if pk := addr.PaymentKeyHash(); pk != zero {
		script := models.PaymentScriptFromAddress(addr)
		pattern.PaymentPart = pk.Bytes()
		pattern.PaymentScript = &script
	}
	if sk := addr.StakeKeyHash(); sk != zero {
		pattern.DelegationPart = sk.Bytes()
	}
	ok := len(pattern.PaymentPart) > 0 || len(pattern.DelegationPart) > 0
	return pattern, ok
}

// exactAddressBalance sums matching live outputs in keyset batches. The
// rendered-address index can provide an exact match once backfill completes.
// Before that, coarse credential candidates still need CBOR comparison.
func (a *NodeAdapter) exactAddressBalance(
	ctx context.Context,
	addr lcommon.Address,
	txn *database.Txn,
) (*unitSums, int, error) {
	db := a.db()
	indexed, err := db.ExactAddressIndexComplete(txn)
	if err != nil {
		return nil, 0, err
	}
	limits := a.summaryLimits.withDefaults()
	query := &models.UtxoWithOrderingQuery{Limit: limits.batch}
	var exactPatterns []models.UtxoAddressPattern
	if indexed {
		query.IndexedExactAddress = []byte(addr.String())
	} else {
		exact, err := models.ExactUtxoAddressPattern(addr)
		if err != nil {
			return nil, 0, err
		}
		exactPatterns = []models.UtxoAddressPattern{exact}
		coarse, ok := exactAddressCandidates(addr)
		if !ok {
			coarse = exact
		}
		query.AddressPatterns = []models.UtxoAddressPattern{coarse}
	}
	sums := newUnitSums()
	count := 0
	candidates := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		var batch []models.UtxoWithOrdering
		if indexed {
			batch, err = db.Metadata().GetUtxosByAddressWithOrdering(
				query, txn.Metadata(),
			)
		} else {
			batch, err = db.UtxosByAddressWithOrdering(ctx, query, txn)
		}
		if err != nil {
			return nil, 0, fmt.Errorf("get exact address UTxOs: %w", err)
		}
		for i := range batch {
			candidates++
			if limits.maxUtxos > 0 && candidates > limits.maxUtxos {
				return nil, 0, fmt.Errorf(
					"more than %d UTxOs read: %w",
					limits.maxUtxos,
					ErrAddressSummaryTooLarge,
				)
			}
			if !indexed {
				output, err := batch[i].Decode()
				if err != nil {
					return nil, 0, fmt.Errorf(
						"decode UTxO %x#%d for exact address match: %w",
						batch[i].TxId,
						batch[i].OutputIdx,
						err,
					)
				}
				match, err := models.MatchesUtxoAddressPatterns(
					output.Address(),
					exactPatterns,
				)
				if err != nil {
					return nil, 0, err
				}
				if !match {
					continue
				}
			}
			count++
			sums.add(batch[i].Utxo)
			if limits.maxAssets > 0 &&
				len(sums.assets) > limits.maxAssets {
				return nil, 0, fmt.Errorf(
					"more than %d distinct assets: %w",
					limits.maxAssets,
					ErrAddressSummaryTooLarge,
				)
			}
		}
		if len(batch) < limits.batch {
			return sums, count, nil
		}
		last := batch[len(batch)-1]
		query.After = &models.UtxoOrderingCursor{
			Slot:       last.TxSlot,
			BlockIndex: last.TxBlockIndex,
			OutputIdx:  last.OutputIdx,
			TxId:       last.TxId,
		}
	}
}

// Address returns summary details for the requested address, with balances
// aggregated across its live UTxOs. Addresses never seen on chain map to
// ErrAddressNotFound; addresses with spent history resolve with a zero
// lovelace balance. A summary that would read more outputs or return more
// distinct assets than its budget fails with ErrAddressSummaryTooLarge.
func (a *NodeAdapter) Address(
	ctx context.Context,
	address string,
) (AddressInfo, error) {
	return a.addressSummary(ctx, address)
}

// parseQueryAddress parses an address or bare payment credential for an
// address query and rejects one encoded for another network. ErrInvalidAddress
// drives the HTTP 400 mapping (errors.Is in the handler); the parse error is
// kept alongside it so logs retain the reason.
func (a *NodeAdapter) parseQueryAddress(
	address string,
) (lcommon.Address, bool, error) {
	addr, isPaymentCred, err := parseAddressOrPaymentCred(address)
	if err != nil {
		return lcommon.Address{}, false, fmt.Errorf(
			"parse address %q: %w: %w",
			address,
			ErrInvalidAddress,
			err,
		)
	}
	// Blockfrost rejects addresses encoded for a different network than
	// the node's; queries match on bare credential hashes, so without
	// this check a foreign-network address would return this network's
	// balances. Bare payment credentials carry no network id.
	if !isPaymentCred && addr.NetworkId() != uint(a.networkID()) {
		return lcommon.Address{}, false, fmt.Errorf(
			"address %q network mismatch: %w",
			address,
			ErrInvalidAddress,
		)
	}
	return addr, isPaymentCred, nil
}

func (a *NodeAdapter) addressSummary(
	ctx context.Context,
	address string,
) (AddressInfo, error) {
	addr, isPaymentCred, err := a.parseQueryAddress(address)
	if err != nil {
		return AddressInfo{}, err
	}

	// Read every query from one snapshot so a block committed
	// mid-request cannot mix two chain states in the response.
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()

	// Full addresses use exact matching so UTxOs at other address
	// forms sharing the payment credential are excluded; bare
	// payment credentials (addr_vkh/script) deliberately aggregate
	// across forms.
	var (
		balance   models.AddressBalance
		sums      *unitSums
		utxoCount int
	)
	if isPaymentCred {
		limits := a.summaryLimits.withDefaults()
		balance, err = db.Metadata().
			GetUtxoBalanceByAddress(
				addr,
				models.UtxoAddressMatchPaymentCred,
				models.AddressBalanceLimits{
					MaxUtxos:  limits.maxUtxos,
					MaxAssets: limits.maxAssets,
				},
				txn.Metadata(),
			)
		if errors.Is(err, models.ErrAddressBalanceLimit) {
			err = fmt.Errorf("%w: %w", ErrAddressSummaryTooLarge, err)
		}
		utxoCount = int(balance.UtxoCount)
	} else {
		sums, utxoCount, err = a.exactAddressBalance(ctx, addr, txn)
	}
	if err != nil {
		return AddressInfo{}, fmt.Errorf(
			"get address balance for %q: %w",
			address,
			err,
		)
	}
	if utxoCount == 0 {
		var hasTransactions bool
		if isPaymentCred {
			// The synthetic enterprise address would only match
			// enterprise usage in the per-address transaction
			// index; a spent-out credential used via base
			// addresses must still resolve, so count across every
			// address carrying the payment credential.
			var txCount int
			txCount, err = db.CountTransactionsByPaymentCred(
				ctx,
				addr.PaymentKeyHash().Bytes(),
				models.PaymentScriptFromAddress(addr),
				txn,
			)
			hasTransactions = txCount > 0
		} else {
			hasTransactions, err = db.HasTransactionsByAddress(ctx, addr, txn)
		}
		if err != nil {
			return AddressInfo{}, fmt.Errorf(
				"count address transactions for %q: %w",
				address,
				err,
			)
		}
		if !hasTransactions {
			return AddressInfo{}, fmt.Errorf(
				"address %q: %w",
				address,
				ErrAddressNotFound,
			)
		}
	}

	// Payment credential balances come from GetUtxoBalanceByAddress, whose
	// assets arrive ordered by (policy id, name),
	// which matches the hex-string unit ordering Blockfrost emits and
	// unitSums reproduces for exact addresses.
	var amounts []AddressAmountInfo
	if sums != nil {
		amounts = sums.amounts()
	} else {
		amounts = make([]AddressAmountInfo, 0, len(balance.Assets)+1)
		amounts = append(amounts, AddressAmountInfo{
			Unit:     "lovelace",
			Quantity: strconv.FormatUint(balance.Lovelace, 10),
		})
		for _, asset := range balance.Assets {
			amounts = append(amounts, AddressAmountInfo{
				Unit: hex.EncodeToString(asset.PolicyId) +
					hex.EncodeToString(asset.Name),
				Quantity: asset.Amount.String(),
			})
		}
	}

	var stakeAddress *string
	if stakeAddr := addr.StakeAddress(); stakeAddr != nil {
		encoded := stakeAddr.String()
		stakeAddress = &encoded
	}

	addrType := "shelley"
	if addr.Type() == lcommon.AddressTypeByron {
		addrType = "byron"
	}

	script := false
	switch addr.Type() {
	case lcommon.AddressTypeScriptKey,
		lcommon.AddressTypeScriptScript,
		lcommon.AddressTypeScriptPointer,
		lcommon.AddressTypeScriptNone:
		script = true
	}

	return AddressInfo{
		Address:      address,
		Amount:       amounts,
		StakeAddress: stakeAddress,
		Type:         addrType,
		Script:       script,
	}, nil
}

func (a *NodeAdapter) AddressUTXOs(
	ctx context.Context,
	address string,
	params PaginationParams,
) ([]AddressUTXOInfo, int, error) {
	return a.addressUTXOs(ctx, address, params, nil)
}

// assetFilter restricts a UTxO listing to outputs holding one asset, or with
// lovelaceOnly to outputs holding no native asset at all.
type assetFilter struct {
	policyID     []byte
	assetName    []byte
	lovelaceOnly bool
}

// parseUTxOAddress parses the address of a UTxO listing. Errors wrap
// ErrInvalidAddress.
func (a *NodeAdapter) parseUTxOAddress(
	address string,
) (lcommon.Address, bool, error) {
	// A bare payment credential lists the UTxOs of every address carrying
	// it, as Blockfrost's paymentCred does, and has no network to check.
	addr, isPaymentCred, err := paymentCredAddress(address)
	if isPaymentCred || err != nil {
		if err != nil {
			err = fmt.Errorf(
				"parse address %q: %w: %w",
				address,
				ErrInvalidAddress,
				err,
			)
		}
		return addr, isPaymentCred, err
	}
	addr, err = lcommon.NewAddress(address)
	if err != nil {
		return lcommon.Address{}, false, fmt.Errorf(
			"parse address %q: %w: %w",
			address,
			ErrInvalidAddress,
			err,
		)
	}
	// The match is on the exact address, so a foreign-network address would
	// list nothing rather than being rejected as Blockfrost does.
	if addr.NetworkId() != uint(a.networkID()) {
		return lcommon.Address{}, false, fmt.Errorf(
			"address %q network mismatch: %w",
			address,
			ErrInvalidAddress,
		)
	}
	return addr, false, nil
}

// ValidateUTxOAddress reports whether the UTxO listings accept address.
func (a *NodeAdapter) ValidateUTxOAddress(address string) error {
	_, _, err := a.parseUTxOAddress(address)
	return err
}

func (a *NodeAdapter) addressUTXOs(ctx context.Context,
	address string,
	params PaginationParams,
	filter *assetFilter,
) ([]AddressUTXOInfo, int, error) {
	addr, isPaymentCred, err := a.parseUTxOAddress(address)
	if err != nil {
		return nil, 0, err
	}

	pattern, err := utxoAddressPattern(addr, isPaymentCred)
	if err != nil {
		return nil, 0, err
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	offset, ok := paginationOffset(params)
	if !ok || offset > math.MaxInt-params.Count-1 {
		return nil, 0, fmt.Errorf(
			"page offset out of range: %w",
			ErrInvalidPaginationParameters,
		)
	}
	requestedEnd := offset + params.Count
	matchLimit := requestedEnd + 1
	var (
		pageRefs []models.UtxoId
		total    int
		indexed  bool
	)
	// The address index carries no asset predicate and is keyed by the
	// exact address, so an asset-filtered or payment-credential listing
	// always takes the bounded candidate scan.
	if filter == nil && !isPaymentCred {
		pageRefs, total, indexed, err = db.UtxoRefsByIndexedAddressPage(
			ctx,
			addr,
			params.Order == PaginationOrderDesc,
			offset,
			params.Count,
			txn,
		)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"get address UTxOs for %q: %w",
				address,
				err,
			)
		}
	}
	if isPaymentCred {
		pageRefs, total, err = a.paymentCredUtxoRefs(
			ctx, pattern, params, offset, filter, txn,
		)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"get address UTxOs for %q: %w",
				address,
				err,
			)
		}
	} else if !indexed {
		query := &models.UtxoWithOrderingQuery{
			AddressPatterns: []models.UtxoAddressPattern{pattern},
			Limit:           matchLimit,
			Descending:      params.Order == PaginationOrderDesc,
		}
		if filter != nil {
			// The asset predicate has no index, so scan every candidate to
			// report the exact total.
			query.Limit = math.MaxInt
			if !filter.lovelaceOnly {
				query.FilterByAsset = true
				query.AssetPolicyID = filter.policyID
				query.AssetName = filter.assetName
			}
		}
		refs, exhausted, scanErr := db.MatchingUtxoRefsByAddressWithOrderingBounded(
			ctx,
			query,
			txn,
			0,
		)
		if scanErr != nil {
			return nil, 0, fmt.Errorf(
				"get address UTxOs for %q: %w",
				address,
				scanErr,
			)
		}
		if filter != nil && filter.lovelaceOnly {
			// The store has no "holds no asset" predicate, so read every
			// candidate's assets and keep the pure-lovelace outputs.
			refs, err = a.lovelaceOnlyUtxoRefs(ctx, refs, txn)
			if err != nil {
				return nil, 0, fmt.Errorf(
					"get address UTxOs for %q: %w",
					address,
					err,
				)
			}
		}
		pageRefs, total = addressUtxoPageRefs(
			refs,
			exhausted,
			offset,
			requestedEnd,
		)
	}

	paged, err := a.orderedUtxosByRefs(ctx, pageRefs, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get address UTxOs for %q: %w",
			address,
			err,
		)
	}
	if len(paged) == 0 {
		//nolint:contextcheck // UtxosWithHistory takes its context from txn
		if err := a.checkListingTarget(
			address, pattern, filter, txn,
		); err != nil {
			return nil, 0, err
		}
	}
	if a.afterUTXOPage != nil {
		a.afterUTXOPage()
	}
	// Block hashes are read in this snapshot so a rollback cannot leave a row
	// without one. Output CBOR resolves through reads of its own; holding the
	// snapshot's connection across them lets concurrent requests exhaust the
	// read pool waiting on each other.
	txBlockHashes, err := a.addressUtxoBlockHashes(ctx, paged, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get block hashes for address UTxOs %q: %w",
			address,
			err,
		)
	}
	txn.Release()

	// Inline datum and reference script are not persisted in metadata rows, so
	// resolve each paged UTxO's CBOR (hot cache -> block LRU -> cold blob) and
	// recover them from the decoded output. Missing entries degrade to nil
	// rather than failing the whole listing.
	utxoCbor, err := a.addressUtxoCbor(paged)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve CBOR for address UTxOs %q: %w",
			address,
			err,
		)
	}

	ret := make([]AddressUTXOInfo, 0, len(paged))
	for _, utxo := range paged {
		txKey := hex.EncodeToString(utxo.TxId)
		var inlineDatum, referenceScriptHash *string
		// A payment-credential listing spans address forms, so each row
		// names the address that holds it.
		holder := address
		if isPaymentCred && len(utxo.Address) > 0 {
			holder = string(utxo.Address)
		}
		ref, err := utxoRef(utxo.Utxo)
		if err != nil {
			return nil, 0, err
		}
		if cborBytes := utxoCbor[ref]; len(cborBytes) > 0 {
			if output, decodeErr := gledger.NewTransactionOutputFromCbor(
				cborBytes,
			); decodeErr == nil {
				inlineDatum, referenceScriptHash = utxoDatumAndScriptRef(output)
				if isPaymentCred {
					holder = output.Address().String()
				}
			}
		}
		if isPaymentCred && holder == address {
			// The store keeps every output's address, so an output without
			// one is a storage fault, not a row to name by the credential.
			return nil, 0, fmt.Errorf(
				"address UTxO %s#%d has no stored holder address",
				txKey,
				utxo.OutputIdx,
			)
		}
		ret = append(ret, AddressUTXOInfo{
			Address:             holder,
			TxHash:              txKey,
			TxIndex:             utxo.OutputIdx,
			OutputIndex:         utxo.OutputIdx,
			Amount:              addressAmountsFromUtxo(utxo.Utxo),
			Block:               txBlockHashes[txKey],
			DataHash:            optionalHexString(utxo.DatumHash),
			InlineDatum:         inlineDatum,
			ReferenceScriptHash: referenceScriptHash,
		})
	}
	return ret, total, nil
}

// paymentCredUtxoRefs pages a payment-credential UTxO listing. The SQL
// credential predicate is the whole match, with no exact-address filtering of
// output CBOR, so the store counts and pages it directly.
func (a *NodeAdapter) paymentCredUtxoRefs(
	ctx context.Context,
	pattern models.UtxoAddressPattern,
	params PaginationParams,
	offset int,
	filter *assetFilter,
	txn *database.Txn,
) ([]models.UtxoId, int, error) {
	db := a.db()
	query := &models.UtxoWithOrderingQuery{
		AddressPatterns: []models.UtxoAddressPattern{pattern},
		Descending:      params.Order == PaginationOrderDesc,
	}
	if filter != nil && filter.lovelaceOnly {
		rows, err := db.UtxosByAddressWithOrdering(ctx, query, txn)
		if err != nil {
			return nil, 0, err
		}
		refs := make([]models.UtxoId, 0, len(rows))
		for _, row := range rows {
			if len(row.Assets) == 0 {
				refs = append(refs, models.UtxoId{
					Hash: row.TxId,
					Idx:  row.OutputIdx,
				})
			}
		}
		page, total := addressUtxoPageRefs(
			refs, true, offset, offset+params.Count,
		)
		return page, total, nil
	}
	if filter != nil {
		query.FilterByAsset = true
		query.AssetPolicyID = filter.policyID
		query.AssetName = filter.assetName
	}
	total, err := db.CountUtxosByAddressWithOrdering(ctx, query, txn)
	if err != nil {
		return nil, 0, err
	}
	if offset >= total {
		return []models.UtxoId{}, total, nil
	}
	query.SkipAssets = true
	query.Limit = params.Count
	query.Offset = offset
	rows, err := db.UtxosByAddressWithOrdering(ctx, query, txn)
	if err != nil {
		return nil, 0, err
	}
	refs := make([]models.UtxoId, 0, len(rows))
	for _, row := range rows {
		refs = append(refs, models.UtxoId{Hash: row.TxId, Idx: row.OutputIdx})
	}
	return refs, total, nil
}

// lovelaceOnlyUtxoRefs keeps the refs, in order, whose outputs hold no
// native asset: Blockfrost's "lovelace" asset selects exactly those.
func (a *NodeAdapter) lovelaceOnlyUtxoRefs(
	ctx context.Context,
	refs []models.UtxoId,
	txn *database.Txn,
) ([]models.UtxoId, error) {
	rows, err := a.orderedUtxosByRefs(ctx, refs, txn)
	if err != nil {
		return nil, err
	}
	kept := make([]models.UtxoId, 0, len(rows))
	for _, row := range rows {
		if len(row.Assets) == 0 {
			kept = append(kept, models.UtxoId{
				Hash: row.TxId,
				Idx:  row.OutputIdx,
			})
		}
	}
	return kept, nil
}

// utxoAddressPattern matches the outputs of an exact address, or of every
// address of a bare payment credential.
func utxoAddressPattern(
	addr lcommon.Address,
	isPaymentCred bool,
) (models.UtxoAddressPattern, error) {
	if !isPaymentCred {
		return models.ExactUtxoAddressPattern(addr)
	}
	// Key and script hashes share one namespace; the credential's prefix
	// says which one it names.
	paymentScript := models.PaymentScriptFromAddress(addr)
	return models.UtxoAddressPattern{
		PaymentPart:   addr.PaymentKeyHash().Bytes(),
		PaymentScript: &paymentScript,
	}, nil
}

// checkListingTarget runs Blockfrost's existence checks for a listing with no
// rows: an address no output ever paid is not found, and so is an asset never
// minted, checked after the address.
func (a *NodeAdapter) checkListingTarget(
	address string,
	pattern models.UtxoAddressPattern,
	filter *assetFilter,
	txn *database.Txn,
) error {
	// Spent outputs count: Blockfrost asks whether any output ever paid the
	// address, not whether one is still live.
	//nolint:contextcheck // UtxosWithHistory takes its context from txn
	outputs, err := a.db().UtxosWithHistory(&models.UtxoHistoryQuery{
		AddressPatterns: []models.UtxoAddressPattern{pattern},
		Status:          models.UtxoHistoryStatusAll,
		Limit:           1,
	}, txn)
	if err != nil {
		return fmt.Errorf("find outputs of %q: %w", address, err)
	}
	if len(outputs) == 0 {
		return fmt.Errorf("address %q: %w", address, ErrAddressNotFound)
	}
	if filter == nil || filter.lovelaceOnly {
		return nil
	}
	known, err := a.assetKnown(
		lcommon.NewBlake2b224(filter.policyID),
		filter.assetName,
		txn.Metadata(),
	)
	if err != nil {
		return err
	}
	if !known {
		return fmt.Errorf(
			"asset %x%x: %w",
			filter.policyID,
			filter.assetName,
			ErrAssetNotFound,
		)
	}
	return nil
}

func addressUtxoPageRefs(
	refs []models.UtxoId,
	exhausted bool,
	offset int,
	requestedEnd int,
) ([]models.UtxoId, int) {
	total := -1

	if exhausted {
		total = len(refs)
	}
	start := min(offset, len(refs))
	end := min(requestedEnd, len(refs))
	return refs[start:end], total
}

// orderedUtxosByRefs fetches full UTxO rows (including assets) for refs in
// a single batch, within txn (pass the same transaction the caller
// resolved refs from, so this reads the identical snapshot rather than a
// later one that may have since spent one of them), and returns them in
// refs' order. A ref whose UTxO was spent before txn's snapshot was taken
// is simply omitted, the same "missing entries degrade" tolerance the
// rest of this file applies to concurrently-changing chain state. The
// returned ordering metadata (TxSlot, TxBlockIndex) is left zero-valued:
// callers of this helper only need it for its embedded Utxo fields, which
// UtxosByRefs already populates in full.
func (a *NodeAdapter) orderedUtxosByRefs(
	ctx context.Context,
	refs []models.UtxoId,
	txn *database.Txn,
) ([]models.UtxoWithOrdering, error) {
	if len(refs) == 0 {
		return []models.UtxoWithOrdering{}, nil
	}
	utxos, err := a.db().
		UtxosByRefs(ctx, refs, txn)
	if err != nil {
		return nil, err
	}
	byRef := make(map[database.UtxoRef]models.Utxo, len(utxos))
	for _, utxo := range utxos {
		ref, err := utxoRef(utxo)
		if err != nil {
			return nil, err
		}
		byRef[ref] = utxo
	}
	ret := make([]models.UtxoWithOrdering, 0, len(refs))
	for _, ref := range refs {
		key, err := utxoIdRef(ref)
		if err != nil {
			return nil, err
		}
		utxo, ok := byRef[key]
		if !ok {
			continue
		}
		ret = append(ret, models.UtxoWithOrdering{Utxo: utxo})
	}
	return ret, nil
}

// utxoIdRef converts a models.UtxoId to the database.UtxoRef key shape
// utxoRef uses, so results keyed by one can be looked up by the other.
func utxoIdRef(id models.UtxoId) (database.UtxoRef, error) {
	txID, err := lcommon.NewBlake2b256Checked(id.Hash)
	if err != nil {
		return database.UtxoRef{}, fmt.Errorf("utxo id: %w", err)
	}
	return database.UtxoRef{TxId: txID, OutputIdx: id.Idx}, nil
}

// addressUtxoCbor resolves the raw output CBOR for the given UTxOs in a single
// batch, keyed by UtxoRef. It is used to recover the inline datum and reference
// script, which are not stored in metadata rows.
func (a *NodeAdapter) addressUtxoCbor(
	utxos []models.UtxoWithOrdering,
) (map[database.UtxoRef][]byte, error) {
	if len(utxos) == 0 {
		return map[database.UtxoRef][]byte{}, nil
	}
	seen := make(map[database.UtxoRef]struct{}, len(utxos))
	refs := make([]database.UtxoRef, 0, len(utxos))
	for _, utxo := range utxos {
		ref, err := utxoRef(utxo.Utxo)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		refs = append(refs, ref)
	}
	return a.db().CborCache().ResolveUtxoCborBatch(refs)
}

// utxoDatumAndScriptRef derives the Blockfrost inline_datum and
// reference_script_hash fields from a decoded transaction output. It returns nil
// for either field the output does not carry: a datum-hash-only output has no
// inline datum, and most outputs have no reference script.
func utxoDatumAndScriptRef(
	output lcommon.TransactionOutput,
) (inlineDatum *string, referenceScriptHash *string) {
	if datum := output.Datum(); datum != nil {
		if raw := datum.Cbor(); len(raw) > 0 {
			encoded := hex.EncodeToString(raw)
			inlineDatum = &encoded
		}
	}
	if scriptRef := output.ScriptRef(); scriptRef != nil {
		hash := scriptRef.Hash()
		encoded := hex.EncodeToString(hash.Bytes())
		referenceScriptHash = &encoded
	}
	return inlineDatum, referenceScriptHash
}

// AddressTransactions returns paginated transaction
// history for the requested address.
func (a *NodeAdapter) AddressTransactions(
	ctx context.Context,
	address string,
	params TransactionRangeParams,
) (_ []AddressTransactionInfo, _ int, err error) {
	// A bare payment credential lists the transactions of every address
	// carrying it, as Blockfrost's paymentCred does.
	addr, isPaymentCred, err := a.parseQueryAddress(address)
	if err != nil {
		return nil, 0, err
	}

	txn, err := a.openRangeSnapshot(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer txn.Release()
	defer finishRangeRead(ctx, txn, &err)
	from, fromSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.From, true,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve address transactions from range: %w",
			err,
		)
	}
	to, toSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.To, false,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve address transactions to range: %w",
			err,
		)
	}

	var (
		txs   []AddressTransactionInfo
		total int
	)
	if fromSatisfiable && toSatisfiable {
		if isPaymentCred {
			txs, total, err = a.paymentCredTransactions(
				ctx, txn, addr, params.Pagination, from, to,
			)
		} else {
			txs, total, err = a.exactAddressTransactions(
				ctx, txn, address, addr, params.Pagination, from, to,
			)
		}
	}
	if err != nil || total > 0 {
		return txs, total, err
	}
	// A listing without a transaction is empty for an address that was on
	// chain; Blockfrost answers 404 for any other.
	pattern, err := utxoAddressPattern(addr, isPaymentCred)
	if err != nil {
		return nil, 0, err
	}
	//nolint:contextcheck // checkListingTarget takes its context from txn
	if err := a.checkListingTarget(address, pattern, nil, txn); err != nil {
		return nil, 0, err
	}
	return []AddressTransactionInfo{}, 0, nil
}

// exactAddressTransactions pages the transactions of an exact address. Count
// and page run in the caller's read transaction, the one that resolved the
// range bounds, so they agree with each other and with those bounds. The page
// query is skipped when the offset is at or past the total, since it can only
// return no rows.
//
// The history is in a strict order, so a page nearer its far end is the same
// rows as the page counted from that end in the opposite order, reversed.
// Reading that page instead skips the fewer rows: the page query walks every
// row before its offset, so the last page of a long history in either order
// would otherwise read the whole history.
func (a *NodeAdapter) exactAddressTransactions(
	ctx context.Context,
	txn *database.Txn,
	address string,
	addr lcommon.Address,
	params PaginationParams,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) ([]AddressTransactionInfo, int, error) {
	db := a.db()
	total, err := db.CountTransactionsByAddress(ctx, addr, from, to, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count address transactions for %q: %w",
			address,
			err,
		)
	}
	offset, ok := paginationOffset(params)
	if !ok || offset >= total {
		return []AddressTransactionInfo{}, total, nil
	}
	end := min(offset+params.Count, total)
	limit, order := params.Count, params.Order
	reversed := total-end < offset
	if reversed {
		offset, limit = total-end, end-offset
		order = PaginationOrderAsc
		if strings.EqualFold(params.Order, PaginationOrderAsc) {
			order = PaginationOrderDesc
		}
	}
	txs, err := db.GetTransactionsByAddressWithOrder(
		ctx, addr, limit, offset, order, from, to, txn,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get address transactions for %q: %w",
			address,
			err,
		)
	}
	if reversed {
		slices.Reverse(txs)
	}
	ret, err := a.transactionPositionInfos(ctx, txs)
	if err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// paymentCredTransactions pages the transactions of a bare payment
// credential. Count and page run in the caller's read transaction, the one
// that resolved the range bounds, so they agree with each other and with those
// bounds.
func (a *NodeAdapter) paymentCredTransactions(
	ctx context.Context,
	txn *database.Txn,
	addr lcommon.Address,
	params PaginationParams,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) ([]AddressTransactionInfo, int, error) {
	db := a.db()
	paymentKey := addr.PaymentKeyHash().Bytes()
	total, err := db.CountTransactionsByPaymentKey(
		ctx, paymentKey, from, to, txn,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count payment credential transactions %x: %w",
			paymentKey,
			err,
		)
	}
	offset, ok := paginationOffset(params)
	if !ok || offset >= total {
		return []AddressTransactionInfo{}, total, nil
	}
	txs, err := db.GetTransactionsByPaymentKey(
		ctx,
		paymentKey,
		params.Count,
		offset,
		params.Order,
		from,
		to,
		txn,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get payment credential transactions %x: %w",
			paymentKey,
			err,
		)
	}
	ret, err := a.transactionPositionInfos(ctx, txs)
	if err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// transactionPositionInfos resolves the block height and block time of each
// transaction. Heights are looked up once per distinct block.
func (a *NodeAdapter) transactionPositionInfos(
	ctx context.Context,
	txs []models.Transaction,
) ([]AddressTransactionInfo, error) {
	blockNumbers := make(map[string]uint64, len(txs))
	ret := make([]AddressTransactionInfo, 0, len(txs))
	for _, tx := range txs {
		blockHashKey := hex.EncodeToString(tx.BlockHash)
		blockHeight, ok := blockNumbers[blockHashKey]
		if !ok {
			block, err := a.ledgerState.BlockByHash(ctx, tx.BlockHash)
			if err != nil {
				return nil, fmt.Errorf(
					"get block for transaction %x: %w",
					tx.Hash,
					err,
				)
			}
			blockHeight = block.Number
			blockNumbers[blockHashKey] = blockHeight
		}

		blockTime, err := a.transactionBlockTime(tx)
		if err != nil {
			return nil, fmt.Errorf(
				"get block time for transaction %x: %w",
				tx.Hash,
				err,
			)
		}
		ret = append(ret, AddressTransactionInfo{
			TxHash:      hex.EncodeToString(tx.Hash),
			TxIndex:     tx.BlockIndex,
			BlockHeight: blockHeight,
			BlockTime:   blockTime,
		})
	}
	return ret, nil
}

// metadataLabelPage returns one page of transactions carrying the label and
// the label's total. Count and page share one read transaction so they agree,
// and the page query is skipped when the offset is at or past the total, since
// it can only return no rows.
func (a *NodeAdapter) metadataLabelPage(
	ctx context.Context,
	label uint64,
	params PaginationParams,
) ([]models.Transaction, int, error) {
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()

	total, err := db.CountTransactionsByMetadataLabel(ctx, label, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count transactions by metadata label %d: %w",
			label,
			err,
		)
	}
	// Blockfrost answers 404 for a label no transaction carries.
	if total == 0 {
		return nil, 0, fmt.Errorf(
			"metadata label %d: %w", label, ErrMetadataLabelNotFound,
		)
	}
	offset, ok := paginationOffset(params)
	if !ok || offset >= total {
		return nil, total, nil
	}

	txs, err := db.GetTransactionsByMetadataLabel(
		ctx,
		label,
		params.Count,
		offset,
		params.Order == PaginationOrderDesc,
		txn,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get transactions by metadata label %d: %w",
			label,
			err,
		)
	}
	return txs, total, nil
}

// MetadataTransactions returns paginated transaction metadata values for the
// requested label in JSON form.
func (a *NodeAdapter) MetadataTransactions(
	ctx context.Context,
	label uint64,
	params PaginationParams,
) ([]MetadataTransactionJSONInfo, int, error) {
	txs, total, err := a.metadataLabelPage(ctx, label, params)
	if err != nil {
		return nil, 0, err
	}

	ret := make([]MetadataTransactionJSONInfo, 0, len(txs))
	for _, tx := range txs {
		rawValue, err := labelcodec.RawValue(tx.Metadata, label)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"extract metadata label %d from tx %x: %w",
				label,
				tx.Hash,
				err,
			)
		}
		jsonValue, err := dbsyncMetadataJSON(rawValue)
		if err != nil {
			// A value JSON cannot carry is served as null, as before.
			jsonValue = nil
		}
		ret = append(ret, MetadataTransactionJSONInfo{
			TxHash:       hex.EncodeToString(tx.Hash),
			JSONMetadata: jsonValue,
		})
	}
	return ret, total, nil
}

// MetadataTransactionsCBOR returns paginated transaction metadata values for
// the requested label in CBOR-hex form.
func (a *NodeAdapter) MetadataTransactionsCBOR(
	ctx context.Context,
	label uint64,
	params PaginationParams,
) ([]MetadataTransactionCBORInfo, int, error) {
	txs, total, err := a.metadataLabelPage(ctx, label, params)
	if err != nil {
		return nil, 0, err
	}

	ret := make([]MetadataTransactionCBORInfo, 0, len(txs))
	for _, tx := range txs {
		cborValue, err := labelcodec.RawValue(tx.Metadata, label)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"extract cbor metadata label %d from tx %x: %w",
				label,
				tx.Hash,
				err,
			)
		}
		ret = append(ret, MetadataTransactionCBORInfo{
			TxHash:   hex.EncodeToString(tx.Hash),
			Metadata: hex.EncodeToString(cborValue),
		})
	}
	return ret, total, nil
}

// Transaction returns summary details for the requested transaction.
func (a *NodeAdapter) Transaction(
	ctx context.Context,
	hash []byte,
) (TransactionInfo, error) {
	tx, block, decodedTx, earlierInBlock, err := a.decodedTransactionInBlock(
		ctx, hash,
	)
	if err != nil {
		return TransactionInfo{}, err
	}

	blockTime, err := a.transactionBlockTime(*tx)
	if err != nil {
		return TransactionInfo{}, err
	}

	size := transactionSize(decodedTx.Cbor())
	withdrawalCount := len(decodedTx.Withdrawals())
	assetMintBurnCount := 0
	if mint := decodedTx.AssetMint(); mint != nil {
		for _, policy := range mint.Policies() {
			assetMintBurnCount += len(mint.Assets(policy))
		}
	}

	var invalidBefore *string
	if v, ok := lcommon.TransactionValidityIntervalLowerBound(
		decodedTx,
	); ok {
		ret := strconv.FormatUint(v, 10)
		invalidBefore = &ret
	}
	var invalidHereafter *string
	if v := decodedTx.TTL(); v != 0 {
		ret := strconv.FormatUint(v, 10)
		invalidHereafter = &ret
	}

	counts := transactionCertificateCounts(tx.Certificates)
	outputs := tx.Outputs
	if !tx.Valid && tx.CollateralReturn != nil {
		outputs = []models.Utxo{*tx.CollateralReturn}
	}
	outputAmount := aggregateTransactionOutputAmount(outputs)
	// A phase-2 invalid transaction pays its forfeited collateral, not its
	// body fee.
	fees := tx.Fee
	if !tx.Valid {
		fees = tx.CollateralFee
	}
	utxoCount := transactionUtxoCount(tx)
	// Transaction types share era IDs; block types are one higher.
	deposit, err := a.transactionDeposit(
		ctx,
		decodedTx,
		uint(decodedTx.Type()), //nolint:gosec // era IDs are small
		tx.Slot,
		earlierInBlock,
	)
	if err != nil {
		return TransactionInfo{}, fmt.Errorf(
			"calculate deposit for transaction %x: %w",
			hash,
			err,
		)
	}

	return TransactionInfo{
		Hash:               hex.EncodeToString(tx.Hash),
		Block:              hex.EncodeToString(tx.BlockHash),
		Slot:               tx.Slot,
		BlockHeight:        block.Number,
		BlockTime:          blockTime,
		Index:              tx.BlockIndex,
		OutputAmount:       outputAmount,
		Fees:               strconv.FormatUint(uint64(fees), 10),
		Deposit:            deposit.String(),
		TreasuryDonation:   bigIntString(decodedTx.Donation()),
		Size:               size,
		UtxoCount:          utxoCount,
		WithdrawalCount:    withdrawalCount,
		MirCertCount:       counts.mirCerts,
		DelegationCount:    counts.delegations,
		StakeCertCount:     counts.stakeCerts,
		PoolUpdateCount:    counts.poolUpdates,
		PoolRetireCount:    counts.poolRetires,
		AssetMintBurnCount: assetMintBurnCount,
		RedeemerCount:      len(tx.Redeemers),
		ValidContract:      tx.Valid,
		InvalidBefore:      invalidBefore,
		InvalidHereafter:   invalidHereafter,
	}, nil
}

// TransactionRejectedError reports a transaction the mempool judged and
// declined, carrying the reason as a separate error rather than only inside
// the message text. Handlers read Cause to report why the transaction was
// rejected instead of recovering it from the formatted message, which only
// works while the sentinel is the outermost prefix.
type TransactionRejectedError struct {
	Cause error
	// AllInputsSpent marks a Conway rejection by the MEMPOOL rule: none of
	// the transaction's spending inputs exist, and cardano-node reports that
	// failure alone, ahead of every ledger rule.
	AllInputsSpent bool
}

func (e *TransactionRejectedError) Error() string {
	if e.Cause == nil {
		return ErrTransactionRejected.Error()
	}
	return ErrTransactionRejected.Error() + ": " + e.Cause.Error()
}

// Unwrap exposes the sentinel and the cause together, so errors.Is matches
// both ErrTransactionRejected and whatever the mempool returned.
func (e *TransactionRejectedError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrTransactionRejected}
	}
	return []error{ErrTransactionRejected, e.Cause}
}

// isLedgerStorageFailure reports whether err came from the node's own storage
// rather than from the transaction being judged. Ledger validation and
// evaluation resolve inputs through the database, so a storage fault returns
// on the same path as a rule violation and would otherwise be reported to the
// caller as a transaction it must fix.
//
// Only the sentinels the database layer raises for its own faults, and the
// mempool's for its confirmed-input lookup, are listed.
// The rule violations are an open, per-era set of gouroboros types with no
// shared marker, so the complement cannot be enumerated instead, and an
// unrecognized error stays a rejection.
func isLedgerStorageFailure(err error) bool {
	return errors.Is(err, dbtypes.ErrBlobStoreUnavailable) ||
		errors.Is(err, database.ErrUtxoCborUnavailable) ||
		errors.Is(err, mempool.ErrInputResolution)
}

// TransactionSubmit submits raw signed transaction CBOR to the mempool.
func (a *NodeAdapter) TransactionSubmit(
	ctx context.Context,
	txCbor []byte,
) (string, error) {
	if a.submitter == nil {
		return "", ErrMempoolUnavailable
	}
	if err := mempool.CheckSubmittedTxSize(a.submitter, txCbor); err != nil {
		return "", &TransactionRejectedError{Cause: err}
	}
	txType, err := safedecode.TransactionType(txCbor)
	if err != nil {
		return "", fmt.Errorf(
			"%w: determine transaction type: %w",
			ErrInvalidTransaction,
			err,
		)
	}
	tx, err := safedecode.Transaction(txType, txCbor)
	if err != nil {
		return "", fmt.Errorf(
			"decode transaction: %w: %w",
			err,
			ErrInvalidTransaction,
		)
	}
	if err := a.submitter.AddTransaction(
		mempool.WithAPISubmission(ctx), txType, txCbor,
	); err != nil {
		if _, ok := errors.AsType[*mempool.MempoolFullError](err); ok {
			return "", fmt.Errorf(
				"submit transaction to mempool: %w: %w",
				err,
				ErrMempoolFull,
			)
		}
		// A stopped mempool, a missing validator and a ledger that kept
		// moving during admission all mean "no verdict was reached", the same
		// condition the nil submitter above reports, so they answer 503 rather
		// than telling the client its transaction was rejected. Everything
		// remaining from AddTransaction is a real admission failure -- a
		// validity interval that has not started, or ledger validation -- and
		// stays a rejection.
		if errors.Is(err, mempool.ErrMempoolStopped) ||
			errors.Is(err, mempool.ErrNilValidator) ||
			errors.Is(err, mempool.ErrPendingStateMoved) {
			return "", fmt.Errorf(
				"%w: %w",
				ErrMempoolUnavailable,
				err,
			)
		}
		// Admission runs ledger validation, which reads the UTxO set from
		// storage. A storage fault there is a node condition rather than a
		// verdict on the transaction, so it must not be reported as a
		// rejection either.
		if isLedgerStorageFailure(err) {
			return "", fmt.Errorf(
				"%w: %w",
				ErrLedgerUnavailable,
				err,
			)
		}
		return "", &TransactionRejectedError{
			Cause:          err,
			AllInputsSpent: allSpendInputsMissing(err),
		}
	}
	return tx.Hash().String(), nil
}

// IncompatibleEraError reports a transaction from an era before Alonzo, which
// has no scripts to evaluate. Era is the name Ogmios reports for it.
type IncompatibleEraError struct {
	Era string
}

func (e *IncompatibleEraError) Error() string {
	return "cannot evaluate a " + e.Era + " era transaction"
}

// TransactionEvaluate evaluates script execution units for raw transaction
// CBOR without submitting the transaction, resolving inputs from additional
// before the ledger's UTxO set.
func (a *NodeAdapter) TransactionEvaluate(
	ctx context.Context,
	txCbor []byte,
	additional []lcommon.Utxo,
) (TransactionEvaluationResponse, error) {
	txType, err := safedecode.TransactionType(txCbor)
	if err != nil {
		return nil, fmt.Errorf(
			"%w: determine transaction type: %w",
			ErrInvalidTransaction,
			err,
		)
	}
	tx, err := safedecode.Transaction(txType, txCbor)
	if err != nil {
		return nil, fmt.Errorf(
			"%w: decode transaction: %w",
			ErrInvalidTransaction,
			err,
		)
	}
	if err := preAlonzoEvaluationError(txType); err != nil {
		return nil, err
	}
	if a.evaluator == nil {
		return nil, ErrLedgerUnavailable
	}
	additional, err = a.reconcileAdditionalUtxos(additional)
	if err != nil {
		return nil, err
	}
	_, _, redeemerExUnits, err := a.evaluator.EvaluateTxWithUtxosContext(
		ctx,
		tx,
		additional,
	)
	if err != nil {
		if errors.Is(err, ledger.ErrEvaluationBusy) {
			return nil, fmt.Errorf("%w: %w", ErrEvaluationOverloaded, err)
		}
		// Evaluation resolves the transaction's inputs from storage, so the
		// same return carries both "this transaction cannot be evaluated"
		// and "this node cannot read its own UTxO set". Only the former is
		// the caller's to fix.
		if isLedgerStorageFailure(err) {
			return nil, fmt.Errorf(
				"%w: %w",
				ErrLedgerUnavailable,
				err,
			)
		}
		// Only a redeemer's script reads the resolved inputs, so Ogmios
		// answers a transaction without redeemers with an empty result
		// whether or not its inputs still exist. Any other resolution
		// failure may be a storage fault and is still reported.
		if !hasRedeemers(tx) && isMissingInputFailure(err) {
			return TransactionEvaluationResponse{}, nil
		}
		return nil, fmt.Errorf(
			"%w: %w",
			ErrTransactionEvaluation,
			err,
		)
	}
	result := make(TransactionEvaluationResponse, len(redeemerExUnits))
	for key, exUnits := range redeemerExUnits {
		purpose := redeemerPurpose(key.Tag)
		if purpose == "" {
			return nil, fmt.Errorf(
				"%w: unsupported redeemer tag %d",
				ErrTransactionEvaluation,
				key.Tag,
			)
		}
		result[fmt.Sprintf("%s:%d", purpose, key.Index)] = ExecutionUnitsResponse{
			Memory: uint64(exUnits.Memory), // nolint:gosec
			Steps:  uint64(exUnits.Steps),  // nolint:gosec
		}
	}
	return result, nil
}

// reconcileAdditionalUtxos drops each supplied UTxO the ledger also holds and
// that agrees with the ledger's output, so evaluation resolves it from the
// ledger. Off-chain SDKs pass every UTxO they resolved, on-chain inputs
// included, and the ledger refuses any supplied entry it also holds. A
// supplied entry that disagrees with the ledger is kept, so the ledger still
// reports it as an overlap, and an entry that names no output is an error
// unless the ledger holds the input.
func (a *NodeAdapter) reconcileAdditionalUtxos(
	additional []lcommon.Utxo,
) ([]lcommon.Utxo, error) {
	if len(additional) == 0 {
		return additional, nil
	}
	kept := make([]lcommon.Utxo, 0, len(additional))
	for _, supplied := range additional {
		var live lcommon.TransactionOutput
		if a.liveUtxos != nil {
			stored, err := a.liveUtxos.UtxoByRef(
				supplied.Id.Id().Bytes(),
				supplied.Id.Index(),
			)
			switch {
			case err == nil:
				live, err = stored.Decode()
				if err != nil {
					return nil, fmt.Errorf(
						"%w: decode ledger UTxO %s: %w",
						ErrLedgerUnavailable,
						supplied.Id.String(),
						err,
					)
				}
			case errors.Is(err, database.ErrUtxoNotFound):
			default:
				return nil, fmt.Errorf(
					"%w: read ledger UTxO %s: %w",
					ErrLedgerUnavailable,
					supplied.Id.String(),
					err,
				)
			}
		}
		if supplied.Output == nil {
			if live == nil {
				return nil, fmt.Errorf(
					"%w: %s",
					ErrAdditionalUtxoUnresolved,
					supplied.Id.String(),
				)
			}
			continue
		}
		if live != nil && suppliedOutputMatchesLedger(supplied.Output, live) {
			continue
		}
		kept = append(kept, supplied)
	}
	return kept, nil
}

// suppliedOutputMatchesLedger reports whether a supplied output describes
// the ledger's output for the same input: the same address, lovelace, datum
// and reference script. The fields are compared individually rather than as
// CBOR because the supplied output is rebuilt from JSON, so its encoding
// (map keys, datum wrapping, script tag) need not match the stored bytes, and
// a script is compared by hash for the same reason. A supplied output with no
// assets matches whatever the ledger holds: Blaze serializes a multi-asset
// Map as {}, so an empty set carries no claim. Any assets a client does
// state must equal the ledger's.
func suppliedOutputMatchesLedger(
	supplied, live lcommon.TransactionOutput,
) bool {
	suppliedAddr, err := supplied.Address().Bytes()
	if err != nil {
		return false
	}
	liveAddr, err := live.Address().Bytes()
	if err != nil || !bytes.Equal(suppliedAddr, liveAddr) {
		return false
	}
	if supplied.Amount().Cmp(live.Amount()) != 0 {
		return false
	}
	if sa := supplied.Assets(); sa != nil && sa.PolicyCount() > 0 {
		la := live.Assets()
		if la == nil || !sa.Compare(la) || !la.Compare(sa) {
			return false
		}
	}
	if !datumHashesEqual(supplied.DatumHash(), live.DatumHash()) {
		return false
	}
	// DatumHash already hashes an inline datum, so only the datum's form is
	// left to compare: a script sees an inline datum and a datum hash as
	// different outputs.
	if (supplied.Datum() == nil) != (live.Datum() == nil) {
		return false
	}
	ss, ls := supplied.ScriptRef(), live.ScriptRef()
	if ss == nil || ls == nil {
		return ss == nil && ls == nil
	}
	return ss.Hash() == ls.Hash()
}

func datumHashesEqual(a, b *lcommon.Blake2b256) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// hasRedeemers reports whether tx, or any of its Dijkstra sub-transactions,
// carries a redeemer.
func hasRedeemers(tx lcommon.Transaction) bool {
	return witnessSetHasRedeemers(tx.Witnesses()) ||
		slices.ContainsFunc(
			lcommon.SubTransactionWitnessSetsFromTransaction(tx),
			witnessSetHasRedeemers,
		)
}

func witnessSetHasRedeemers(witnesses lcommon.TransactionWitnessSet) bool {
	if witnesses == nil || witnesses.Redeemers() == nil {
		return false
	}
	for range witnesses.Redeemers().Iter() {
		return true
	}
	return false
}

// isMissingInputFailure reports an input that resolution found absent or
// already spent, rather than one it could not read.
func isMissingInputFailure(err error) bool {
	if !errors.Is(err, lcommon.ErrInputResolution) &&
		!errors.Is(err, lcommon.ErrReferenceInputResolution) {
		return false
	}
	return errors.Is(err, database.ErrUtxoNotFound) ||
		errors.Is(err, ledger.ErrUtxoAlreadyConsumed)
}

// TransactionCBOR returns raw signed transaction CBOR bytes for the requested
// transaction hash.
func (a *NodeAdapter) TransactionCBOR(
	ctx context.Context,
	hash []byte,
) ([]byte, error) {
	_, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	txCbor := decodedTx.Cbor()
	if len(txCbor) == 0 {
		return nil, fmt.Errorf(
			"transaction %x CBOR unavailable",
			hash,
		)
	}
	return txCbor, nil
}

// TransactionMetadata returns metadata labels for the requested transaction as
// JSON values.
func (a *NodeAdapter) TransactionMetadata(
	ctx context.Context,
	hash []byte,
) ([]TransactionMetadataInfo, error) {
	entries, err := a.transactionMetadataEntries(ctx, hash)
	if err != nil {
		return nil, err
	}
	ret := make([]TransactionMetadataInfo, 0, len(entries))
	for _, entry := range entries {
		// A value JSON cannot carry is served as null.
		jsonMetadata, err := dbsyncMetadataJSON(entry.CborValue)
		if err != nil {
			jsonMetadata = nil
		}
		ret = append(ret, TransactionMetadataInfo{
			Label:        strconv.FormatUint(entry.Label, 10),
			JSONMetadata: jsonMetadata,
		})
	}
	return ret, nil
}

// TransactionMetadataCBOR returns metadata labels for the requested transaction
// as CBOR hex values.
func (a *NodeAdapter) TransactionMetadataCBOR(
	ctx context.Context,
	hash []byte,
) ([]TransactionMetadataCBORInfo, error) {
	entries, err := a.transactionMetadataEntries(ctx, hash)
	if err != nil {
		return nil, err
	}
	ret := make([]TransactionMetadataCBORInfo, 0, len(entries))
	for _, entry := range entries {
		ret = append(ret, TransactionMetadataCBORInfo{
			Label:        strconv.FormatUint(entry.Label, 10),
			CBORMetadata: hex.EncodeToString(entry.CborValue),
		})
	}
	return ret, nil
}

// TransactionUTXOs returns inputs and outputs for the requested transaction.
func (a *NodeAdapter) TransactionUTXOs(
	ctx context.Context,
	hash []byte,
) (TransactionUTXOsInfo, error) {
	tx, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return TransactionUTXOsInfo{}, err
	}

	decodedOutputs := decodedTx.Outputs()
	txOutputs := slices.Clone(tx.Outputs)
	isCollateralReturn := false
	if !tx.Valid && tx.CollateralReturn != nil {
		txOutputs = []models.Utxo{*tx.CollateralReturn}
		isCollateralReturn = true
	}
	slices.SortFunc(txOutputs, func(a, b models.Utxo) int {
		return cmp.Compare(a.OutputIdx, b.OutputIdx)
	})
	outputs := make([]TransactionOutputInfo, 0, len(txOutputs))
	for _, output := range txOutputs {
		// Resolve the decoded output so inline datum and reference script hash
		// can be recovered from the transaction CBOR (they are not persisted in
		// metadata rows). A phase-2 invalid transaction's collateral return is
		// held separately from the discarded regular outputs.
		var decodedOutput lcommon.TransactionOutput
		if isCollateralReturn {
			decodedOutput = decodedTx.CollateralReturn()
		} else if outputIndex := int(output.OutputIdx); outputIndex < len(decodedOutputs) {
			decodedOutput = decodedOutputs[outputIndex]
		}
		address := ""
		var inlineDatum, referenceScriptHash *string
		if decodedOutput != nil {
			address = decodedOutput.Address().String()
			inlineDatum, referenceScriptHash = utxoDatumAndScriptRef(
				decodedOutput,
			)
		}
		// A phase-2 invalid transaction's collateral return is the one UTxO
		// it creates, so it is listed as a regular output with its spender.
		outputs = append(outputs, TransactionOutputInfo{
			Address:             address,
			Amount:              addressAmountsFromUtxo(output),
			OutputIndex:         output.OutputIdx,
			DataHash:            optionalHexString(output.DatumHash),
			InlineDatum:         inlineDatum,
			ReferenceScriptHash: referenceScriptHash,
			ConsumedByTx:        optionalHexString(output.SpentAtTxHash),
		})
	}
	// db-sync records a collateral return of a valid transaction too, and
	// Blockfrost lists it after the regular outputs. The ledger never makes
	// it spendable, so no output row holds it; read it from the body.
	if !isCollateralReturn {
		if output := decodedTx.CollateralReturn(); output != nil {
			info, err := collateralReturnOutputInfo(
				output,
				uint32(len(decodedOutputs)), // #nosec G115 -- bounded by the transaction size
			)
			if err != nil {
				return TransactionUTXOsInfo{}, fmt.Errorf(
					"collateral return of %x: %w",
					hash,
					err,
				)
			}
			outputs = append(outputs, info)
		}
	}

	ordered := transactionUTXOInputs(tx)
	inputUtxos := make([]models.Utxo, 0, len(ordered))
	for _, item := range ordered {
		inputUtxos = append(inputUtxos, item.utxo)
	}
	inputCbor, err := a.transactionInputCbor(inputUtxos)
	if err != nil {
		return TransactionUTXOsInfo{}, fmt.Errorf(
			"resolve transaction input CBOR for %x: %w",
			hash,
			err,
		)
	}

	inputs := make([]TransactionInputInfo, 0, len(ordered))
	for _, item := range ordered {
		input := item.utxo
		ref, err := utxoRef(input)
		if err != nil {
			return TransactionUTXOsInfo{}, err
		}
		input.Cbor = inputCbor[ref]
		info, err := a.transactionInputInfoFromUtxo(
			input,
			item.collateral,
			item.reference,
		)
		if err != nil {
			return TransactionUTXOsInfo{}, fmt.Errorf(
				"resolve input address for %x:%d: %w",
				input.TxId,
				input.OutputIdx,
				err,
			)
		}
		inputs = append(inputs, info)
	}

	return TransactionUTXOsInfo{
		Hash:    hex.EncodeToString(tx.Hash),
		Inputs:  inputs,
		Outputs: outputs,
	}, nil
}

// collateralReturnOutputInfo describes a collateral return output decoded
// from a transaction body, at the index after the last regular output.
func collateralReturnOutputInfo(
	output lcommon.TransactionOutput,
	index uint32,
) (TransactionOutputInfo, error) {
	utxo, err := outputAsUtxo(output)
	if err != nil {
		return TransactionOutputInfo{}, err
	}
	var dataHash *string
	if dh := output.DatumHash(); dh != nil {
		v := hex.EncodeToString(dh[:])
		dataHash = &v
	}
	inlineDatum, referenceScriptHash := utxoDatumAndScriptRef(output)
	return TransactionOutputInfo{
		Address:             output.Address().String(),
		Amount:              lovelaceAmount(utxo),
		OutputIndex:         index,
		DataHash:            dataHash,
		InlineDatum:         inlineDatum,
		ReferenceScriptHash: referenceScriptHash,
		Collateral:          true,
	}, nil
}

// transactionUTXOInput is one entry of a transaction's input listing.
type transactionUTXOInput struct {
	utxo       models.Utxo
	collateral bool
	reference  bool
}

// transactionUTXOInputs lists a transaction's inputs as Blockfrost does:
// reference inputs, then spent inputs, then collateral inputs, each group in
// ledger input order (transaction hash, then index). An output that is both
// spent and pledged as collateral appears once in each group.
func transactionUTXOInputs(tx *models.Transaction) []transactionUTXOInput {
	groups := []struct {
		utxos      []models.Utxo
		collateral bool
		reference  bool
	}{
		{utxos: tx.ReferenceInputs, reference: true},
		{utxos: tx.Inputs},
		{utxos: tx.Collateral, collateral: true},
	}
	ret := make(
		[]transactionUTXOInput,
		0,
		len(tx.ReferenceInputs)+len(tx.Inputs)+len(tx.Collateral),
	)
	for _, group := range groups {
		sorted := slices.Clone(group.utxos)
		slices.SortFunc(sorted, compareUtxoRefs)
		for _, utxo := range sorted {
			ret = append(ret, transactionUTXOInput{
				utxo:       utxo,
				collateral: group.collateral,
				reference:  group.reference,
			})
		}
	}
	return ret
}

func (a *NodeAdapter) transactionInputCbor(
	inputGroups ...[]models.Utxo,
) (map[database.UtxoRef][]byte, error) {
	seen := map[database.UtxoRef]struct{}{}
	refs := []database.UtxoRef{}
	for _, inputs := range inputGroups {
		for _, input := range inputs {
			ref, err := utxoRef(input)
			if err != nil {
				return nil, err
			}
			if _, ok := seen[ref]; ok {
				continue
			}
			seen[ref] = struct{}{}
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		return map[database.UtxoRef][]byte{}, nil
	}
	return a.db().CborCache().ResolveUtxoCborBatch(refs)
}

func utxoRef(utxo models.Utxo) (database.UtxoRef, error) {
	txID, err := lcommon.NewBlake2b256Checked(utxo.TxId)
	if err != nil {
		return database.UtxoRef{}, fmt.Errorf("utxo transaction id: %w", err)
	}
	return database.UtxoRef{
		TxId:      txID,
		OutputIdx: utxo.OutputIdx,
	}, nil
}

func transactionInputRef(input lcommon.TransactionInput) database.UtxoRef {
	var txID [32]byte
	copy(txID[:], input.Id().Bytes())
	return database.UtxoRef{
		TxId:      txID,
		OutputIdx: input.Index(),
	}
}

// TransactionDelegations returns delegation certificates in the requested
// transaction.
func (a *NodeAdapter) TransactionDelegations(
	ctx context.Context,
	hash []byte,
) ([]TransactionDelegationInfo, error) {
	tx, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	epoch, err := a.ledgerState.SlotToEpoch(tx.Slot)
	if err != nil {
		return nil, fmt.Errorf(
			"get active delegation epoch for transaction %x: %w",
			hash,
			err,
		)
	}
	activeEpoch := epoch.EpochId + 2
	networkID := a.networkID()

	certs, err := transactionCertificatesByType(
		hash,
		tx,
		decodedTx,
		lcommon.CertificateTypeStakeDelegation,
		lcommon.CertificateTypeStakeRegistrationDelegation,
		lcommon.CertificateTypeStakeVoteDelegation,
		lcommon.CertificateTypeStakeVoteRegistrationDelegation,
	)
	if err != nil {
		return nil, err
	}
	ret := []TransactionDelegationInfo{}
	for _, cert := range certs {
		var stakeCredential lcommon.Credential
		var poolKeyHash lcommon.PoolKeyHash
		switch c := cert.Certificate.(type) {
		case *lcommon.StakeDelegationCertificate:
			if c.StakeCredential == nil {
				continue
			}
			stakeCredential = *c.StakeCredential
			poolKeyHash = c.PoolKeyHash
		case *lcommon.StakeRegistrationDelegationCertificate:
			stakeCredential = c.StakeCredential
			poolKeyHash = c.PoolKeyHash
		case *lcommon.StakeVoteDelegationCertificate:
			stakeCredential = c.StakeCredential
			poolKeyHash = c.PoolKeyHash
		case *lcommon.StakeVoteRegistrationDelegationCertificate:
			stakeCredential = c.StakeCredential
			poolKeyHash = c.PoolKeyHash
		default:
			continue
		}
		address, err := stakeAddressFromCredential(stakeCredential, networkID)
		if err != nil {
			return nil, fmt.Errorf(
				"convert delegation stake address for transaction %x cert %d: %w",
				hash,
				cert.Index,
				err,
			)
		}
		ret = append(ret, TransactionDelegationInfo{
			Address:     address,
			PoolID:      lcommon.PoolId(poolKeyHash).String(),
			Index:       cert.Index,
			CertIndex:   cert.Index,
			ActiveEpoch: activeEpoch,
		})
	}
	return ret, nil
}

// TransactionStakeAddresses returns stake registration/deregistration
// certificates in the requested transaction.
func (a *NodeAdapter) TransactionStakeAddresses(
	ctx context.Context,
	hash []byte,
) ([]TransactionStakeAddressInfo, error) {
	tx, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	networkID := a.networkID()

	certs, err := transactionCertificatesByType(
		hash,
		tx,
		decodedTx,
		lcommon.CertificateTypeStakeRegistration,
		lcommon.CertificateTypeStakeDeregistration,
		lcommon.CertificateTypeRegistration,
		lcommon.CertificateTypeDeregistration,
		lcommon.CertificateTypeStakeRegistrationDelegation,
		lcommon.CertificateTypeStakeVoteRegistrationDelegation,
		lcommon.CertificateTypeVoteRegistrationDelegation,
	)
	if err != nil {
		return nil, err
	}
	ret := []TransactionStakeAddressInfo{}
	for _, cert := range certs {
		var stakeCredential lcommon.Credential
		var registration bool
		switch c := cert.Certificate.(type) {
		case *lcommon.StakeRegistrationCertificate:
			stakeCredential = c.StakeCredential
			registration = true
		case *lcommon.RegistrationCertificate:
			stakeCredential = c.StakeCredential
			registration = true
		case *lcommon.StakeRegistrationDelegationCertificate:
			stakeCredential = c.StakeCredential
			registration = true
		case *lcommon.StakeVoteRegistrationDelegationCertificate:
			stakeCredential = c.StakeCredential
			registration = true
		case *lcommon.VoteRegistrationDelegationCertificate:
			stakeCredential = c.StakeCredential
			registration = true
		case *lcommon.StakeDeregistrationCertificate:
			stakeCredential = c.StakeCredential
		case *lcommon.DeregistrationCertificate:
			stakeCredential = c.StakeCredential
		default:
			continue
		}
		address, err := stakeAddressFromCredential(stakeCredential, networkID)
		if err != nil {
			return nil, fmt.Errorf(
				"convert stake address for transaction %x cert %d: %w",
				hash,
				cert.Index,
				err,
			)
		}
		ret = append(ret, TransactionStakeAddressInfo{
			Address:      address,
			CertIndex:    cert.Index,
			Registration: registration,
		})
	}
	return ret, nil
}

// TransactionWithdrawals returns reward withdrawals in the requested
// transaction.
func (a *NodeAdapter) TransactionWithdrawals(
	ctx context.Context,
	hash []byte,
) ([]TransactionWithdrawalInfo, error) {
	_, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}

	return transactionWithdrawals(decodedTx.Withdrawals()), nil
}

func transactionWithdrawals(
	withdrawals map[*lcommon.Address]*big.Int,
) []TransactionWithdrawalInfo {
	accounts := make([]*lcommon.Address, 0, len(withdrawals))
	for address := range withdrawals {
		if address != nil {
			accounts = append(accounts, address)
		}
	}
	// A CBOR map's wire order is lost on decode. db-sync inserts withdrawals
	// in the ledger's map order, which Blockfrost lists; bech32 text order
	// differs from it.
	slices.SortFunc(accounts, compareRewardAccounts)
	ret := make([]TransactionWithdrawalInfo, 0, len(accounts))
	for _, address := range accounts {
		amount := "0"
		if v := withdrawals[address]; v != nil {
			amount = v.String()
		}
		ret = append(ret, TransactionWithdrawalInfo{
			Address: address.String(),
			Amount:  amount,
		})
	}
	return ret
}

// compareRewardAccounts orders reward accounts as the ledger's Ord instance
// does: network, then credential kind (a script before a key hash), then the
// credential hash.
func compareRewardAccounts(x, y *lcommon.Address) int {
	if c := cmp.Compare(x.NetworkId(), y.NetworkId()); c != 0 {
		return c
	}
	if c := cmp.Compare(
		rewardCredentialRank(x),
		rewardCredentialRank(y),
	); c != 0 {
		return c
	}
	xHash, yHash := x.StakeKeyHash(), y.StakeKeyHash()
	return bytes.Compare(xHash[:], yHash[:])
}

func rewardCredentialRank(addr *lcommon.Address) int {
	if addr.Type() == lcommon.AddressTypeNoneScript {
		return 0
	}
	return 1
}

// TransactionMIRs returns MIR certificate reward targets in the requested
// transaction.
func (a *NodeAdapter) TransactionMIRs(
	ctx context.Context,
	hash []byte,
) ([]TransactionMIRInfo, error) {
	tx, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	certs, err := transactionCertificatesByType(
		hash,
		tx,
		decodedTx,
		lcommon.CertificateTypeMoveInstantaneousRewards,
	)
	if err != nil {
		return nil, err
	}

	networkID := a.networkID()
	ret := []TransactionMIRInfo{}
	for _, cert := range certs {
		c, ok := cert.Certificate.(*lcommon.MoveInstantaneousRewardsCertificate)
		if !ok {
			continue
		}
		pot := ""
		switch c.Reward.Source {
		case uint(lcommon.MirSourceReserves):
			pot = "reserve"
		case uint(lcommon.MirSourceTreasury):
			pot = "treasury"
		}
		for credential, amount := range c.Reward.RewardsAmount() {
			address, err := stakeAddressFromCredential(*credential, networkID)
			if err != nil {
				return nil, fmt.Errorf(
					"convert MIR stake address for transaction %x cert %d: %w",
					hash,
					cert.Index,
					err,
				)
			}
			if amount == nil {
				return nil, fmt.Errorf(
					"MIR delta missing for transaction %x cert %d",
					hash,
					cert.Index,
				)
			}
			ret = append(ret, TransactionMIRInfo{
				Address: address,
				// delta_coin is signed, so the rendered amount
				// keeps the sign rather than being formatted as
				// an unsigned coin.
				Amount:    amount.String(),
				CertIndex: cert.Index,
				Pot:       pot,
			})
		}
	}
	slices.SortFunc(ret, func(a, b TransactionMIRInfo) int {
		if c := cmp.Compare(a.CertIndex, b.CertIndex); c != 0 {
			return c
		}
		return cmp.Compare(a.Address, b.Address)
	})
	return ret, nil
}

// TransactionPoolUpdates returns pool registration certificates in the
// requested transaction.
func (a *NodeAdapter) TransactionPoolUpdates(
	ctx context.Context,
	hash []byte,
) ([]TransactionPoolUpdateInfo, error) {
	tx, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	epoch, err := a.ledgerState.SlotToEpoch(tx.Slot)
	if err != nil {
		return nil, fmt.Errorf(
			"get active pool epoch for transaction %x: %w",
			hash,
			err,
		)
	}
	certs, err := transactionCertificatesByType(
		hash,
		tx,
		decodedTx,
		lcommon.CertificateTypePoolRegistration,
	)
	if err != nil {
		return nil, err
	}

	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	certSlot, err := poolCertificateSlot(db, txn, tx)
	if err != nil {
		return nil, fmt.Errorf(
			"get certificate slot for transaction %x: %w", hash, err,
		)
	}

	networkID := a.networkID()
	ret := []TransactionPoolUpdateInfo{}
	for _, cert := range certs {
		c, ok := cert.Certificate.(*lcommon.PoolRegistrationCertificate)
		if !ok {
			continue
		}
		pool, err := db.GetPool(ctx, c.Operator, true, txn)
		if err != nil && !errors.Is(err, models.ErrPoolNotFound) {
			return nil, fmt.Errorf(
				"get pool for transaction %x cert %d: %w",
				hash,
				cert.Index,
				err,
			)
		}
		metadata, err := transactionPoolMetadata(db, txn, c.PoolMetadata)
		if err != nil {
			return nil, fmt.Errorf(
				"get pool metadata for transaction %x cert %d: %w",
				hash,
				cert.Index,
				err,
			)
		}
		owners := make([]string, 0, len(c.PoolOwners))
		for _, owner := range c.PoolOwners {
			address, err := stakeAddressFromCredential(
				lcommon.Credential{
					CredType:   lcommon.CredentialTypeAddrKeyHash,
					Credential: lcommon.CredentialHash(owner),
				},
				networkID,
			)
			if err != nil {
				return nil, fmt.Errorf(
					"convert pool owner address for transaction %x cert %d: %w",
					hash,
					cert.Index,
					err,
				)
			}
			owners = append(owners, address)
		}

		rewardAccountCredential := poolRewardAccountCredential(c)
		rewardAccount, err := stakeAddressFromCredential(
			rewardAccountCredential,
			networkID,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"convert pool reward account for transaction %x cert %d: %w",
				hash,
				cert.Index,
				err,
			)
		}

		history, err := poolRegistrationsBefore(
			db, txn, pool, c.Operator, certSlot, tx.Slot,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"get pool registrations for transaction %x cert %d: %w",
				hash,
				cert.Index,
				err,
			)
		}

		ret = append(ret, TransactionPoolUpdateInfo{
			ActiveEpoch: poolRegistrationActiveEpoch(
				history, certSlot, epoch.EpochId,
			),
			CertIndex:     cert.Index,
			FixedCost:     strconv.FormatUint(c.Cost, 10),
			MarginCost:    ratToFloat64(&c.Margin),
			Metadata:      metadata,
			Owners:        owners,
			Pledge:        strconv.FormatUint(c.Pledge, 10),
			PoolID:        lcommon.PoolId(c.Operator).String(),
			Relays:        transactionPoolRelaysInfo(c.Relays),
			RewardAccount: rewardAccount,
			VrfKey:        hex.EncodeToString(c.VrfKeyHash.Bytes()),
		})
	}
	return ret, nil
}

// poolCertificateSlot is the slot tx's pool certificates take effect at: the
// ledger context slot of a certified Leios closure, which the stored
// registrations carry and which precedes the slot tx was applied at, or else
// that applied slot. Ranking the certificate's own registration against the
// applied slot would count it as its own predecessor.
func poolCertificateSlot(
	db *database.Database,
	txn *database.Txn,
	tx *models.Transaction,
) (uint64, error) {
	slot, ok, err := db.Metadata().GetTransactionLedgerContextSlot(
		tx.ID, txn.Metadata(),
	)
	if err != nil {
		return 0, err
	}
	if ok {
		return slot, nil
	}
	return tx.Slot, nil
}

// poolRegistrationsBefore returns the pool's registration in effect just
// before slot, and the retirements filed before slot, for
// poolRegistrationActiveEpoch, counting only the certificates applied at or
// before appliedSlot, the slot of the certificate's own transaction. A
// certified closure applied after that transaction was not in the ledger when
// the certificate applied, even when its context slot precedes slot. GetPool
// carries only the latest registration, which for a pool's newest
// certificate is that certificate itself, so an update would otherwise look
// like a first registration.
func poolRegistrationsBefore(
	db *database.Database,
	txn *database.Txn,
	pool *models.Pool,
	operator lcommon.PoolKeyHash,
	slot uint64,
	appliedSlot uint64,
) (*models.Pool, error) {
	ret := &models.Pool{}
	if pool == nil || slot == 0 {
		return ret, nil
	}
	registrations, err := db.Metadata().GetPoolRegistrationsAppliedAtSlot(
		[]lcommon.PoolKeyHash{operator}, slot-1, appliedSlot, txn.Metadata(),
	)
	if err != nil {
		return nil, err
	}
	ret.Registration = registrations
	// The pool's own retirements are only its latest one, so a later
	// retirement would hide an earlier one that ended the registration
	// this certificate follows.
	retirements, err := db.Metadata().GetPoolRetirementsBeforeSlot(
		pool.ID, slot, appliedSlot, txn.Metadata(),
	)
	if err != nil {
		return nil, err
	}
	ret.Retirement = retirements
	return ret, nil
}

// poolRegistrationActiveEpoch is the epoch db-sync, and so Blockfrost,
// reports a pool registration in a transaction at slot, in epoch, as taking
// effect: two epochs on when the pool is not registered at that point, and
// three for an update of a registered pool. The ledger applies a first
// registration at once but defers a re-registration to the next epoch
// boundary, and both then wait for the stake snapshot.
//
// The pool is registered when an earlier registration exists and no
// retirement filed after the latest one has taken effect by epoch; a
// re-registration cancels a pending retirement. Certificates are compared by
// slot only, so a second registration of the pool in the same block counts as
// a first one.
func poolRegistrationActiveEpoch(
	pool *models.Pool,
	slot uint64,
	epoch uint64,
) uint64 {
	if pool == nil {
		return epoch + 2
	}
	var latest uint64
	registered := false
	for _, reg := range pool.Registration {
		if reg.AddedSlot < slot && (!registered || reg.AddedSlot > latest) {
			latest = reg.AddedSlot
			registered = true
		}
	}
	if !registered {
		return epoch + 2
	}
	for _, ret := range pool.Retirement {
		if ret.AddedSlot > latest && ret.AddedSlot < slot &&
			ret.Epoch <= epoch {
			return epoch + 2
		}
	}
	return epoch + 3
}

// transactionPoolMetadata returns a pool registration certificate's metadata
// anchor with the off-chain fields of the document fetched for that anchor's
// URL and hash. A document fetched for a later registration at the same URL
// carries a different hash and is not used.
func transactionPoolMetadata(
	db *database.Database,
	txn *database.Txn,
	anchor *lcommon.PoolMetadata,
) (*TransactionPoolMetadataInfo, error) {
	if anchor == nil {
		return nil, nil
	}
	metadataHash := anchor.Hash.Bytes()
	doc, err := db.Metadata().GetOffchainMetadata(
		models.OffchainMetadataSourcePool,
		anchor.Url,
		metadataHash,
		txn.Metadata(),
	)
	if err != nil {
		return nil, err
	}
	ret := &TransactionPoolMetadataInfo{
		URL:  anchor.Url,
		Hash: hex.EncodeToString(metadataHash),
	}
	// tx_content_pool_certs has no error object, so a failed fetch reads the
	// same as one never made: the anchor with null off-chain fields.
	if fields := buildPoolExtendedMetadata(
		anchor.Url, metadataHash, doc,
	); fields != nil {
		ret.Ticker = fields.Ticker
		ret.Name = fields.Name
		ret.Description = fields.Description
		ret.Homepage = fields.Homepage
	}
	return ret, nil
}

// TransactionPoolRetires returns pool retirement certificates in the requested
// transaction.
func (a *NodeAdapter) TransactionPoolRetires(
	ctx context.Context,
	hash []byte,
) ([]TransactionPoolRetireInfo, error) {
	tx, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	certs, err := transactionCertificatesByType(
		hash,
		tx,
		decodedTx,
		lcommon.CertificateTypePoolRetirement,
	)
	if err != nil {
		return nil, err
	}

	ret := []TransactionPoolRetireInfo{}
	for _, cert := range certs {
		c, ok := cert.Certificate.(*lcommon.PoolRetirementCertificate)
		if !ok {
			continue
		}
		ret = append(ret, TransactionPoolRetireInfo{
			PoolID:        lcommon.PoolId(c.PoolKeyHash).String(),
			CertIndex:     cert.Index,
			RetiringEpoch: c.Epoch,
		})
	}
	return ret, nil
}

// TransactionRedeemers returns Plutus redeemers stored for the requested
// transaction.
func (a *NodeAdapter) TransactionRedeemers(
	ctx context.Context,
	hash []byte,
) ([]TransactionRedeemerInfo, error) {
	tx, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}

	// db-sync inserts a transaction's redeemers in witness map order (tag,
	// then index) and Blockfrost sorts them by index alone, so ties on index
	// fall back to tag.
	redeemers := slices.Clone(tx.Redeemers)
	slices.SortFunc(redeemers, func(a, b models.Redeemer) int {
		if c := cmp.Compare(a.Index, b.Index); c != 0 {
			return c
		}
		return cmp.Compare(a.Tag, b.Tag)
	})
	if len(redeemers) == 0 {
		return []TransactionRedeemerInfo{}, nil
	}

	pparams, err := a.protocolParamsForSlot(ctx, tx.Slot)
	if err != nil {
		return nil, fmt.Errorf(
			"get protocol parameters for transaction %x redeemer fees: %w",
			hash,
			err,
		)
	}
	protocolMajor, err := protocolMajorFromPParams(pparams)
	if err != nil {
		return nil, fmt.Errorf(
			"get protocol version for transaction %x redeemer metadata: %w",
			hash,
			err,
		)
	}
	metadata, err := a.transactionRedeemerMetadata(
		hash,
		tx,
		decodedTx,
		protocolMajor,
	)
	if err != nil {
		return nil, err
	}
	executionCosts, err := executionCostsFromPParams(pparams)
	if err != nil {
		return nil, fmt.Errorf(
			"get execution prices for transaction %x redeemer fees: %w",
			hash,
			err,
		)
	}
	ret := make([]TransactionRedeemerInfo, 0, len(redeemers))
	for _, redeemer := range redeemers {
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTag(redeemer.Tag),
			Index: redeemer.Index,
		}
		dataHash := lcommon.Blake2b256Hash(redeemer.Data)
		redeemerMetadata, ok := metadata[key]
		if !ok {
			return nil, fmt.Errorf(
				"resolve redeemer metadata for transaction %x tag=%d index=%d",
				hash,
				redeemer.Tag,
				redeemer.Index,
			)
		}
		fee := redeemerExecutionFee(
			executionCosts,
			redeemer.ExUnitsMemory,
			redeemer.ExUnitsCPU,
		)
		dataHashHex := hex.EncodeToString(dataHash.Bytes())
		ret = append(ret, TransactionRedeemerInfo{
			// Blockfrost's deprecated datum_hash is the redeemer data hash
			// for every purpose, not the spent output's datum hash.
			DatumHash: dataHashHex,
			TxIndex:   int(redeemer.Index),
			Purpose: redeemerPurpose(
				lcommon.RedeemerTag(redeemer.Tag),
			),
			ScriptHash:       redeemerMetadata.ScriptHash,
			RedeemerDataHash: dataHashHex,
			UnitMem:          strconv.FormatUint(redeemer.ExUnitsMemory, 10),
			UnitSteps:        strconv.FormatUint(redeemer.ExUnitsCPU, 10),
			Fee:              strconv.FormatUint(fee, 10),
		})
	}
	return ret, nil
}

// TransactionRequiredSigners returns the required signers (extra signing key
// hashes) declared in the requested transaction.
func (a *NodeAdapter) TransactionRequiredSigners(
	ctx context.Context,
	hash []byte,
) ([]TransactionRequiredSignerInfo, error) {
	_, decodedTx, err := a.decodedTransactionByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	signers := decodedTx.RequiredSigners()
	ret := make([]TransactionRequiredSignerInfo, 0, len(signers))
	for _, signer := range signers {
		ret = append(ret, TransactionRequiredSignerInfo{
			WitnessHash: hex.EncodeToString(signer.Bytes()),
		})
	}
	return ret, nil
}

// addressUtxoBlockHashes maps the producing transactions of utxos to their
// block hashes, reading in txn so the hashes come from the snapshot the rows
// were read in.
func (a *NodeAdapter) addressUtxoBlockHashes(
	ctx context.Context,
	utxos []models.UtxoWithOrdering,
	txn *database.Txn,
) (map[string]string, error) {
	ret := make(map[string]string, len(utxos))
	if len(utxos) == 0 {
		return ret, nil
	}

	hashes := make([][]byte, 0, len(utxos))
	seen := make(map[string]struct{}, len(utxos))
	for _, utxo := range utxos {
		txKey := hex.EncodeToString(utxo.TxId)
		if _, ok := seen[txKey]; ok {
			continue
		}
		seen[txKey] = struct{}{}
		hashes = append(hashes, utxo.TxId)
	}

	blockHashes, err := a.db().GetTransactionBlockHashes(ctx, hashes, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"get transaction block hashes for address UTxO block mapping: %w",
			err,
		)
	}
	for txHash, blockHash := range blockHashes {
		ret[hex.EncodeToString([]byte(txHash))] = hex.EncodeToString(blockHash)
	}
	return ret, nil
}

// transactionIndexInSlice returns the position of the transaction with hash
// in txs, trying the stored block index first, or -1 when it is absent.
func transactionIndexInSlice(
	txs []lcommon.Transaction,
	hash []byte,
	index uint32,
) int {
	if int(index) < len(txs) && bytes.Equal(txs[index].Hash().Bytes(), hash) {
		return int(index)
	}
	for i, tx := range txs {
		if bytes.Equal(tx.Hash().Bytes(), hash) {
			return i
		}
	}
	return -1
}

func (a *NodeAdapter) decodedTransactionByHash(
	ctx context.Context,
	hash []byte,
) (*models.Transaction, lcommon.Transaction, error) {
	tx, _, decodedTx, _, err := a.decodedTransactionInBlock(ctx, hash)
	if err != nil {
		return nil, nil, err
	}
	return tx, decodedTx, nil
}

// decodedTransactionInBlock returns the stored transaction with hash, its
// block, the decoded transaction and the decoded transactions before it in
// the block.
func (a *NodeAdapter) decodedTransactionInBlock(
	ctx context.Context,
	hash []byte,
) (
	*models.Transaction,
	models.Block,
	lcommon.Transaction,
	[]lcommon.Transaction,
	error,
) {
	tx, err := a.db().GetTransactionByHash(ctx, hash, nil)
	if err != nil {
		return nil, models.Block{}, nil, nil, fmt.Errorf(
			"get transaction by hash %x: %w",
			hash,
			err,
		)
	}
	if tx == nil {
		return nil, models.Block{}, nil, nil, fmt.Errorf(
			"transaction %x: %w",
			hash,
			ErrTransactionNotFound,
		)
	}
	block, err := a.ledgerState.BlockByHash(ctx, tx.BlockHash)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return nil, models.Block{}, nil, nil, fmt.Errorf(
				"transaction %x block %x: %w",
				hash,
				tx.BlockHash,
				ErrTransactionNotFound,
			)
		}
		return nil, models.Block{}, nil, nil, fmt.Errorf(
			"get block for transaction %x: %w",
			hash,
			err,
		)
	}
	decodedTransactions, err := a.ledgerState.BlockTransactions(ctx, block)
	if err != nil {
		return nil, models.Block{}, nil, nil, fmt.Errorf(
			"get transactions for block %x for transaction %x: %w",
			tx.BlockHash,
			hash,
			err,
		)
	}
	index := transactionIndexInSlice(decodedTransactions, hash, tx.BlockIndex)
	if index < 0 || index >= len(decodedTransactions) {
		return nil, models.Block{}, nil, nil, fmt.Errorf(
			"transaction %x not found in block %x: %w",
			hash,
			tx.BlockHash,
			ErrTransactionNotFound,
		)
	}
	return tx, block, decodedTransactions[index], decodedTransactions[:index], nil
}

type transactionCertificate struct {
	Certificate lcommon.Certificate
	Index       int
}

type transactionRedeemerMetadata struct {
	ScriptHash string
}

func (a *NodeAdapter) transactionMetadataEntries(
	ctx context.Context,
	hash []byte,
) ([]labelcodec.Entry, error) {
	tx, err := a.db().GetTransactionByHash(ctx, hash, nil)
	if err != nil {
		return nil, fmt.Errorf(
			"get transaction by hash %x: %w",
			hash,
			err,
		)
	}
	if tx == nil {
		return nil, fmt.Errorf(
			"transaction %x: %w",
			hash,
			ErrTransactionNotFound,
		)
	}
	if len(tx.Metadata) == 0 {
		return []labelcodec.Entry{}, nil
	}

	entries, err := labelcodec.EntriesFromCBOR(tx.Metadata)
	if err != nil {
		return nil, fmt.Errorf(
			"decode transaction metadata %x: %w",
			hash,
			err,
		)
	}
	return entries, nil
}

func transactionCertificatesByType(
	hash []byte,
	tx *models.Transaction,
	decodedTx lcommon.Transaction,
	certTypes ...lcommon.CertificateType,
) ([]transactionCertificate, error) {
	allowed := make(map[uint]struct{}, len(certTypes))
	for _, certType := range certTypes {
		allowed[uint(certType)] = struct{}{}
	}

	decodedCerts := decodedTx.Certificates()
	ret := []transactionCertificate{}
	for _, certRow := range tx.Certificates {
		if _, ok := allowed[certRow.CertType]; !ok {
			continue
		}
		certIndex := int(certRow.CertIndex)
		if certIndex >= len(decodedCerts) {
			return nil, fmt.Errorf(
				"transaction %x cert index %d out of range",
				hash,
				certIndex,
			)
		}
		ret = append(ret, transactionCertificate{
			Certificate: decodedCerts[certIndex],
			Index:       certIndex,
		})
	}
	slices.SortFunc(ret, func(a, b transactionCertificate) int {
		return cmp.Compare(a.Index, b.Index)
	})
	return ret, nil
}

func (a *NodeAdapter) transactionRedeemerMetadata(
	hash []byte,
	tx *models.Transaction,
	decodedTx lcommon.Transaction,
	protocolMajor uint,
) (map[lcommon.RedeemerKey]transactionRedeemerMetadata, error) {
	ret := make(map[lcommon.RedeemerKey]transactionRedeemerMetadata)
	if len(tx.Redeemers) == 0 {
		return ret, nil
	}

	inputCbor, err := a.transactionInputCbor(tx.Inputs)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve transaction redeemer input CBOR for %x: %w",
			hash,
			err,
		)
	}
	inputsByRef := make(map[database.UtxoRef]models.Utxo, len(tx.Inputs))
	for _, input := range tx.Inputs {
		ref, err := utxoRef(input)
		if err != nil {
			return nil, err
		}
		inputsByRef[ref] = input
	}

	resolvedInputs := make(map[string]lcommon.Utxo, len(decodedTx.Inputs()))
	for _, input := range decodedTx.Inputs() {
		ref := transactionInputRef(input)
		utxo, ok := inputsByRef[ref]
		if !ok {
			continue
		}
		utxo.Cbor = inputCbor[ref]
		if len(utxo.Cbor) == 0 {
			continue
		}
		output, err := gledger.NewTransactionOutputFromCbor(utxo.Cbor)
		if err != nil {
			return nil, fmt.Errorf(
				"decode redeemer input output %s for transaction %x: %w",
				input.String(),
				hash,
				err,
			)
		}
		resolvedInputs[input.String()] = lcommon.Utxo{
			Id:     input,
			Output: output,
		}
	}

	witnessDatums := map[lcommon.Blake2b256]*lcommon.Datum{}
	if witnesses := decodedTx.Witnesses(); witnesses != nil {
		for _, datum := range witnesses.PlutusData() {
			tmpDatum := datum
			witnessDatums[datum.Hash()] = &tmpDatum
		}
	}

	var mint lcommon.MultiAsset[lcommon.MultiAssetTypeMint]
	if decodedTx.AssetMint() != nil {
		mint = *decodedTx.AssetMint()
	}

	// A spend redeemer indexes the inputs in ledger set order, which a body
	// need not list them in.
	spendInputs := gscript.SortInputs(decodedTx.Inputs())
	for _, redeemer := range tx.Redeemers {
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTag(redeemer.Tag),
			Index: redeemer.Index,
		}
		if key.Tag == lcommon.RedeemerTagGuarding {
			scriptHash, err := guardingRedeemerScriptHash(decodedTx, key.Index)
			if err != nil {
				return nil, fmt.Errorf(
					"resolve guarding redeemer for transaction %x index=%d: %w",
					hash,
					redeemer.Index,
					err,
				)
			}
			ret[key] = transactionRedeemerMetadata{
				ScriptHash: hex.EncodeToString(scriptHash.Bytes()),
			}
			continue
		}
		purpose, err := gscript.BuildScriptPurpose(
			key,
			resolvedInputs,
			spendInputs,
			mint,
			decodedTx.Certificates(),
			decodedTx.Withdrawals(),
			decodedTx.VotingProcedures(),
			decodedTx.ProposalProcedures(),
			witnessDatums,
			protocolMajor,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"build script purpose for transaction %x tag=%d index=%d: %w",
				hash,
				redeemer.Tag,
				redeemer.Index,
				err,
			)
		}
		// Unreachable against gouroboros v0.191.2, which returns an error on
		// every path that yields no purpose. Kept deliberately: a nil purpose
		// reaching the caller would be a silent wrong answer, and this
		// package was already broken once by an upstream change to exactly
		// this function's contract.
		if purpose == nil {
			return nil, fmt.Errorf(
				"build script purpose for transaction %x tag=%d index=%d",
				hash,
				redeemer.Tag,
				redeemer.Index,
			)
		}
		ret[key] = transactionRedeemerMetadata{
			ScriptHash: hex.EncodeToString(purpose.ScriptHash().Bytes()),
		}
	}
	return ret, nil
}

// guardingRedeemerScriptHash resolves a guarding redeemer, which
// gscript.BuildScriptPurpose cannot: it takes no guards set. The index is a
// position in the body's guards (key 14) in serialized order, and only a
// script credential there names a script.
func guardingRedeemerScriptHash(
	tx lcommon.Transaction,
	index uint32,
) (lcommon.ScriptHash, error) {
	var guards []lcommon.Credential
	if guarded, ok := tx.(interface {
		GuardingCredentials() []lcommon.Credential
	}); ok {
		guards = guarded.GuardingCredentials()
	}
	if uint64(index) >= uint64(len(guards)) {
		return lcommon.ScriptHash{}, fmt.Errorf(
			"guard index %d out of range of %d guards",
			index,
			len(guards),
		)
	}
	guard := guards[index]
	if guard.CredType != lcommon.CredentialTypeScriptHash {
		return lcommon.ScriptHash{}, fmt.Errorf(
			"guard index %d is not a script credential",
			index,
		)
	}
	return lcommon.ScriptHash(guard.Credential), nil
}

func (a *NodeAdapter) transactionInputInfoFromUtxo(
	utxo models.Utxo,
	collateral bool,
	reference bool,
) (TransactionInputInfo, error) {
	addr, err := a.addressFromUtxo(utxo)
	if err != nil {
		return TransactionInputInfo{}, err
	}
	// Inputs reference outputs produced by earlier transactions; their inline
	// datum and reference script are recovered from the resolved output CBOR
	// (populated by transactionInputCbor) since neither is persisted in
	// metadata rows. Missing CBOR degrades both fields to nil.
	var inlineDatum, referenceScriptHash *string
	if len(utxo.Cbor) > 0 {
		if output, decodeErr := utxo.Decode(); decodeErr == nil {
			inlineDatum, referenceScriptHash = utxoDatumAndScriptRef(output)
		}
	}
	amount := addressAmountsFromUtxo(utxo)
	// Blockfrost reads neither the native assets nor the reference script
	// of an output pledged as collateral, only its lovelace.
	if collateral {
		amount = lovelaceAmount(utxo)
		referenceScriptHash = nil
	}
	return TransactionInputInfo{
		Address:             addr,
		Amount:              amount,
		TxHash:              hex.EncodeToString(utxo.TxId),
		OutputIndex:         utxo.OutputIdx,
		DataHash:            optionalHexString(utxo.DatumHash),
		Collateral:          collateral,
		InlineDatum:         inlineDatum,
		ReferenceScriptHash: referenceScriptHash,
		// db-sync answers false, not null, for an input that is not a
		// reference input.
		Reference: &reference,
	}, nil
}

func compareUtxoRefs(a, b models.Utxo) int {
	if ret := bytes.Compare(a.TxId, b.TxId); ret != 0 {
		return ret
	}
	return cmp.Compare(a.OutputIdx, b.OutputIdx)
}

func (a *NodeAdapter) addressFromUtxo(
	utxo models.Utxo,
) (string, error) {
	if len(utxo.Cbor) > 0 {
		output, err := utxo.Decode()
		if err == nil {
			return output.Address().String(), nil
		}
	}

	networkID := a.networkID()
	switch {
	case len(utxo.PaymentKey) == lcommon.AddressHashSize &&
		len(utxo.StakingKey) == lcommon.AddressHashSize:
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey,
			networkID,
			utxo.PaymentKey,
			utxo.StakingKey,
		)
		if err == nil {
			return addr.String(), nil
		}
	case len(utxo.PaymentKey) == lcommon.AddressHashSize:
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyNone,
			networkID,
			utxo.PaymentKey,
			nil,
		)
		if err == nil {
			return addr.String(), nil
		}
	}
	return "", fmt.Errorf(
		"address not resolvable for utxo %x:%d: CBOR unavailable and no payment key hash stored",
		utxo.TxId,
		utxo.OutputIdx,
	)
}

func (a *NodeAdapter) networkID() uint8 {
	cfg := a.ledgerState.CardanoNodeConfig()
	if cfg == nil || cfg.ShelleyGenesis() == nil {
		return lcommon.AddressNetworkTestnet
	}
	if cfg.ShelleyGenesis().NetworkId == "Mainnet" {
		return lcommon.AddressNetworkMainnet
	}
	return lcommon.AddressNetworkTestnet
}

func stakeAddressFromCredential(
	credential lcommon.Credential,
	networkID uint8,
) (string, error) {
	addressType := uint8(lcommon.AddressTypeNoneKey)
	if credential.CredType == lcommon.CredentialTypeScriptHash {
		addressType = lcommon.AddressTypeNoneScript
	}
	addr, err := lcommon.NewAddressFromParts(
		addressType,
		networkID,
		nil,
		credential.Credential.Bytes(),
	)
	if err != nil {
		return "", err
	}
	return addr.String(), nil
}

func poolRewardAccountCredential(
	cert *lcommon.PoolRegistrationCertificate,
) lcommon.Credential {
	credType := uint(lcommon.CredentialTypeAddrKeyHash)
	hash := cert.RewardAccount[:]
	rawCbor := cert.Cbor()
	if len(rawCbor) > 0 {
		raw, _, err := safedecode.Cbor[[]cbor.RawMessage](rawCbor)
		if err == nil && len(raw) > 6 {
			rewardAddrBytes, _, err := safedecode.Cbor[[]byte](raw[6])
			if err == nil &&
				len(rewardAddrBytes) == 29 {
				if (rewardAddrBytes[0] & 0xF0) == 0xF0 {
					credType = lcommon.CredentialTypeScriptHash
				}
				hash = rewardAddrBytes[1:]
			}
		}
	}
	return lcommon.Credential{
		CredType:   credType,
		Credential: lcommon.CredentialHash(lcommon.NewBlake2b224(hash)),
	}
}

func redeemerPurpose(tag lcommon.RedeemerTag) string {
	switch tag {
	case lcommon.RedeemerTagSpend:
		return "spend"
	case lcommon.RedeemerTagMint:
		return "mint"
	case lcommon.RedeemerTagCert:
		return "cert"
	case lcommon.RedeemerTagReward:
		return "reward"
	case lcommon.RedeemerTagVoting:
		return "vote"
	case lcommon.RedeemerTagProposing:
		return "propose"
	case lcommon.RedeemerTagGuarding:
		return "guard"
	default:
		return ""
	}
}

func executionCostsFromPParams(
	pparams lcommon.ProtocolParameters,
) (lcommon.ExUnitPrice, error) {
	switch pp := pparams.(type) {
	case *alonzo.AlonzoProtocolParameters:
		return pp.ExecutionCosts, nil
	case *babbage.BabbageProtocolParameters:
		return pp.ExecutionCosts, nil
	case *conway.ConwayProtocolParameters:
		return pp.ExecutionCosts, nil
	case *dijkstra.DijkstraProtocolParameters:
		return pp.ExecutionCosts, nil
	default:
		return lcommon.ExUnitPrice{}, fmt.Errorf(
			"protocol parameters %T do not include execution prices",
			pparams,
		)
	}
}

func protocolMajorFromPParams(
	pparams lcommon.ProtocolParameters,
) (uint, error) {
	switch pp := pparams.(type) {
	case *alonzo.AlonzoProtocolParameters:
		return pp.ProtocolMajor, nil
	case *babbage.BabbageProtocolParameters:
		return pp.ProtocolMajor, nil
	case *conway.ConwayProtocolParameters:
		return pp.ProtocolVersion.Major, nil
	case *dijkstra.DijkstraProtocolParameters:
		return pp.ProtocolVersion.Major, nil
	default:
		return 0, fmt.Errorf(
			"protocol parameters %T do not include Plutus script contexts",
			pparams,
		)
	}
}

func redeemerExecutionFee(
	executionCosts lcommon.ExUnitPrice,
	memory uint64,
	steps uint64,
) uint64 {
	if executionCosts.MemPrice == nil || executionCosts.StepPrice == nil {
		return 0
	}
	memCost := new(big.Rat).Mul(
		executionCosts.MemPrice.ToBigRat(),
		new(big.Rat).SetUint64(memory),
	)
	stepCost := new(big.Rat).Mul(
		executionCosts.StepPrice.ToBigRat(),
		new(big.Rat).SetUint64(steps),
	)
	return ceilRatToUint64(new(big.Rat).Add(memCost, stepCost))
}

func ceilRatToUint64(v *big.Rat) uint64 {
	if v == nil || v.Sign() <= 0 {
		return 0
	}
	num := new(big.Int).Set(v.Num())
	den := new(big.Int).Set(v.Denom())
	q, r := new(big.Int).QuoRem(num, den, new(big.Int))
	if r.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	if !q.IsUint64() {
		return math.MaxUint64
	}
	return q.Uint64()
}

func transactionPoolRelaysInfo(
	relays []lcommon.PoolRelay,
) []TransactionPoolRelayInfo {
	ret := make([]TransactionPoolRelayInfo, 0, len(relays))
	for _, relay := range relays {
		info := TransactionPoolRelayInfo{}
		if relay.Port != nil {
			port := int(*relay.Port)
			info.Port = &port
		}
		if relay.Ipv4 != nil {
			info.IPv4 = relay.Ipv4.String()
		}
		if relay.Ipv6 != nil {
			info.IPv6 = relay.Ipv6.String()
		}
		if relay.Hostname != nil {
			if relay.Type == lcommon.PoolRelayTypeMultiHostName {
				info.DNSSrv = *relay.Hostname
			} else {
				info.DNS = *relay.Hostname
			}
		}
		ret = append(ret, info)
	}
	return ret
}

type certificateCounts struct {
	mirCerts    int
	delegations int
	stakeCerts  int
	poolUpdates int
	poolRetires int
}

func transactionCertificateCounts(
	certs []models.Certificate,
) certificateCounts {
	var ret certificateCounts
	for _, cert := range certs {
		certType := cert.CertType
		if certType == uint(lcommon.CertificateTypeMoveInstantaneousRewards) {
			ret.mirCerts++
		}
		switch certType {
		case uint(lcommon.CertificateTypeStakeDelegation),
			uint(lcommon.CertificateTypeStakeRegistrationDelegation),
			uint(lcommon.CertificateTypeStakeVoteDelegation),
			uint(lcommon.CertificateTypeStakeVoteRegistrationDelegation):
			ret.delegations++
		}
		switch certType {
		case uint(lcommon.CertificateTypeStakeRegistration),
			uint(lcommon.CertificateTypeStakeDeregistration),
			uint(lcommon.CertificateTypeRegistration),
			uint(lcommon.CertificateTypeDeregistration),
			uint(lcommon.CertificateTypeStakeRegistrationDelegation),
			uint(lcommon.CertificateTypeStakeVoteRegistrationDelegation),
			uint(lcommon.CertificateTypeVoteRegistrationDelegation):
			ret.stakeCerts++
		}
		switch certType {
		case uint(lcommon.CertificateTypePoolRegistration):
			ret.poolUpdates++
		case uint(lcommon.CertificateTypePoolRetirement):
			ret.poolRetires++
		}
	}
	return ret
}

func aggregateTransactionOutputAmount(
	outputs []models.Utxo,
) []AddressAmountInfo {
	amounts := map[string]uint64{}
	for _, output := range outputs {
		amounts["lovelace"] += uint64(output.Amount)
		for _, asset := range output.Assets {
			unit := hex.EncodeToString(asset.PolicyId) +
				hex.EncodeToString(asset.Name)
			amounts[unit] += uint64(asset.Amount)
		}
	}
	ret := make([]AddressAmountInfo, 0, len(amounts))
	if lovelace, ok := amounts["lovelace"]; ok {
		ret = append(ret, AddressAmountInfo{
			Unit:     "lovelace",
			Quantity: strconv.FormatUint(lovelace, 10),
		})
		delete(amounts, "lovelace")
	}
	keys := make([]string, 0, len(amounts))
	for unit := range amounts {
		keys = append(keys, unit)
	}
	slices.Sort(keys)
	for _, unit := range keys {
		ret = append(ret, AddressAmountInfo{
			Unit:     unit,
			Quantity: strconv.FormatUint(amounts[unit], 10),
		})
	}
	return ret
}

func (a *NodeAdapter) transactionDeposit(
	ctx context.Context,
	tx lcommon.Transaction,
	eraID uint,
	slot uint64,
	earlierInBlock []lcommon.Transaction,
) (*big.Int, error) {
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	baselines := &ledgerImportBaselines{ls: a.ledgerState, ctx: ctx}
	defer baselines.close()
	return a.transactionDepositFrom(db, ctx, tx, eraID, slot, &poolStateBefore{
		ctx:                  ctx,
		db:                   db,
		txn:                  txn,
		slot:                 slot,
		storedBefore:         slot,
		preceding:            bodiesAppliedBefore(earlierInBlock),
		ledgerImportBaseline: baselines.lookup,
	})
}

// bodiesAppliedBefore returns the transaction bodies the ledger applies
// before tx: every level of the earlier transactions, in ledger apply order.
func bodiesAppliedBefore(
	earlier []lcommon.Transaction,
) []lcommon.Transaction {
	ret := make([]lcommon.Transaction, 0, len(earlier))
	for _, e := range earlier {
		ret = append(ret, ledger.TransactionLevelsForApply(e)...)
	}
	return ret
}

// transactionDepositFrom nets the deposits tx pays against the refunds it
// collects, under the rules of era eraID, an era ID rather than a block type,
// with the protocol parameters stored in db. pools is the pool registration
// state before tx. A Dijkstra transaction's sub-transactions have no /txs
// entry of their own and the enclosing body balances the whole batch, so
// every level counts, each seeing the state the levels before it left. The
// result is negative when the refunds exceed the deposits.
func (a *NodeAdapter) transactionDepositFrom(
	db *database.Database,
	ctx context.Context,
	tx lcommon.Transaction,
	eraID uint,
	slot uint64,
	pools *poolStateBefore,
) (*big.Int, error) {
	era := eras.GetEraById(eraID)
	if era == nil || era.CertDepositFunc == nil {
		return new(big.Int), nil
	}
	// A transaction that fails phase-2 validation applies only its
	// collateral: the ledger stages none of its certificates and charges no
	// deposit.
	if !tx.IsValid() {
		return new(big.Int), nil
	}
	pparams, err := a.protocolParamsForSlotFrom(db, ctx, slot)
	if err != nil {
		return nil, err
	}
	keyDeposit, err := era.CertDepositFunc(
		&lcommon.StakeRegistrationCertificate{}, pparams,
	)
	if err != nil {
		if errors.Is(err, eras.ErrIncompatibleProtocolParams) {
			return new(big.Int), nil
		}
		return nil, err
	}
	stake := &stakeDepositsBefore{
		state:      pools,
		keyDeposit: keyDeposit,
		deposits:   make(map[stakeDepositKey]*uint64),
	}
	if err := stake.replay(era, pparams); err != nil {
		if errors.Is(err, eras.ErrIncompatibleProtocolParams) {
			return new(big.Int), nil
		}
		return nil, err
	}
	total := new(big.Int)
	for _, level := range ledger.TransactionLevelsForApply(tx) {
		levelTotal, err := levelDeposit(era, pparams, level, stake, pools)
		if err != nil {
			if errors.Is(err, eras.ErrIncompatibleProtocolParams) {
				return new(big.Int), nil
			}
			return nil, err
		}
		total.Add(total, levelTotal)
		pools.preceding = append(pools.preceding, level)
	}
	return total, nil
}

// levelDeposit nets the deposits one transaction level pays against the
// refunds it collects, recording its stake registrations in stake.
func levelDeposit(
	era *eras.EraDesc,
	pparams lcommon.ProtocolParameters,
	level lcommon.Transaction,
	stake *stakeDepositsBefore,
	pools *poolStateBefore,
) (*big.Int, error) {
	total := new(big.Int)
	for _, proposal := range level.ProposalProcedures() {
		total.Add(total, new(big.Int).SetUint64(proposal.Deposit()))
	}
	// The ledger charges a pool registration's deposit at most once per pool
	// in a body, and only when the pool is not registered before it;
	// re-registering a registered pool updates its parameters for free.
	seenPools := make(map[lcommon.PoolKeyHash]struct{})
	for _, cert := range level.Certificates() {
		// A pool retirement refunds its deposit at the epoch boundary that
		// reaps the pool, not in the transaction.
		switch c := cert.(type) {
		case *lcommon.StakeDeregistrationCertificate:
			refund, err := stake.held(c.StakeCredential)
			if err != nil {
				return nil, err
			}
			stake.set(c.StakeCredential, nil)
			total.Sub(total, new(big.Int).SetUint64(refund))
			continue
		case *lcommon.DeregistrationCertificate:
			stake.set(c.StakeCredential, nil)
			total.Sub(total, new(big.Int).SetUint64(c.Amount))
			continue
		case *lcommon.DeregistrationDrepCertificate:
			total.Sub(total, new(big.Int).SetUint64(c.Amount))
			continue
		}
		deposit, err := era.CertDepositFunc(cert, pparams)
		if err != nil {
			return nil, err
		}
		if cred, ok := stakeRegistrationCredential(cert); ok {
			stake.set(cred, &deposit)
		}
		if reg, ok := cert.(*lcommon.PoolRegistrationCertificate); ok &&
			deposit > 0 {
			if _, seen := seenPools[reg.Operator]; seen {
				continue
			}
			seenPools[reg.Operator] = struct{}{}
			due, err := lcommon.PoolRegistrationDepositDue(
				pools, pools.slot, reg.Operator,
			)
			if err != nil {
				return nil, fmt.Errorf(
					"pool %x registration deposit: %w",
					reg.Operator.Bytes(),
					err,
				)
			}
			if !due {
				continue
			}
		}
		total.Add(total, new(big.Int).SetUint64(deposit))
	}
	return total, nil
}

// stakeDepositKey identifies a stake credential.
type stakeDepositKey struct {
	credType uint
	hash     lcommon.CredentialHash
}

// stakeDepositsBefore resolves the refund of a legacy stake deregistration
// as gouroboros' conwayValueConservationDeposits prices it: the deposit the
// credential's live registration paid, the key deposit when that was not
// recorded, and nothing for a credential that is not registered. It reads the
// stored registration history before state.storedBefore, then the
// certificates of state.preceding and of the transaction's own earlier
// certificates, which deposits records.
type stakeDepositsBefore struct {
	state      *poolStateBefore
	keyDeposit uint64
	// deposits maps a credential certificates in the block have touched to
	// the deposit its registration paid, or to nil once deregistered.
	deposits map[stakeDepositKey]*uint64
}

func stakeDepositKeyOf(cred lcommon.Credential) stakeDepositKey {
	return stakeDepositKey{credType: cred.CredType, hash: cred.Credential}
}

func (s *stakeDepositsBefore) set(cred lcommon.Credential, deposit *uint64) {
	s.deposits[stakeDepositKeyOf(cred)] = deposit
}

// stakeRegistrationCredential returns the credential a certificate registers,
// for the certificates that pay a key deposit.
func stakeRegistrationCredential(
	cert lcommon.Certificate,
) (lcommon.Credential, bool) {
	switch c := cert.(type) {
	case *lcommon.StakeRegistrationCertificate:
		return c.StakeCredential, true
	case *lcommon.RegistrationCertificate:
		return c.StakeCredential, true
	case *lcommon.StakeRegistrationDelegationCertificate:
		return c.StakeCredential, true
	case *lcommon.StakeVoteRegistrationDelegationCertificate:
		return c.StakeCredential, true
	case *lcommon.VoteRegistrationDelegationCertificate:
		return c.StakeCredential, true
	}
	return lcommon.Credential{}, false
}

// replay applies the stake registrations and deregistrations of the bodies
// applied before the transaction. They share its block, so the deposit a
// registration among them paid is the one era prices under pparams.
func (s *stakeDepositsBefore) replay(
	era *eras.EraDesc,
	pparams lcommon.ProtocolParameters,
) error {
	for _, body := range s.state.preceding {
		if !body.IsValid() {
			continue
		}
		for _, cert := range body.Certificates() {
			switch c := cert.(type) {
			case *lcommon.StakeDeregistrationCertificate:
				s.set(c.StakeCredential, nil)
				continue
			case *lcommon.DeregistrationCertificate:
				s.set(c.StakeCredential, nil)
				continue
			}
			cred, ok := stakeRegistrationCredential(cert)
			if !ok {
				continue
			}
			deposit, err := era.CertDepositFunc(cert, pparams)
			if err != nil {
				return err
			}
			s.set(cred, &deposit)
		}
	}
	return nil
}

// held returns the refund a legacy stake deregistration of cred collects.
func (s *stakeDepositsBefore) held(cred lcommon.Credential) (uint64, error) {
	if deposit, ok := s.deposits[stakeDepositKeyOf(cred)]; ok {
		if deposit == nil {
			return 0, nil
		}
		return *deposit, nil
	}
	registered, deposit, err := s.stored(cred)
	if err != nil {
		return 0, fmt.Errorf(
			"stake credential %s deposit: %w",
			cred.Hash().String(),
			err,
		)
	}
	if !registered {
		return 0, nil
	}
	if deposit == nil {
		return s.keyDeposit, nil
	}
	return *deposit, nil
}

// stored reports whether cred is registered in the stored rows before
// state.storedBefore, and the deposit its registration recorded, choosing
// between the newest registration certificate and the snapshot import
// baseline as ledger.stakeRegistrationAsOf does. A credential the stored rows
// hold nothing for falls back to the ledger's import baseline.
func (s *stakeDepositsBefore) stored(
	cred lcommon.Credential,
) (bool, *uint64, error) {
	if s.state.stakeRegistration != nil {
		return s.state.stakeRegistration(cred)
	}
	if s.state.storedBefore == 0 {
		return false, nil, nil
	}
	credentialTag, err := models.CredentialTagFromUint(cred.CredType)
	if err != nil {
		return false, nil, err
	}
	at := min(s.state.storedBefore-1, uint64(math.MaxInt64))
	latest, err := s.state.db.GetLatestAccountRegistrationAtOrBefore(
		s.state.ctx, credentialTag, cred.Credential[:], at, s.state.txn,
	)
	if err != nil {
		return false, nil, err
	}
	imported, err := s.state.db.GetAccountImportRegistrationByCredential(
		s.state.ctx, credentialTag, cred.Credential[:], s.state.txn,
	)
	if err != nil {
		return false, nil, err
	}
	switch {
	case imported != nil && imported.AddedSlot <= at &&
		(latest == nil || imported.AddedSlot > latest.AddedSlot ||
			(imported.AddedSlot == latest.AddedSlot &&
				latest.Action == "registered")):
		return true, imported.Deposit, nil
	case latest != nil && latest.Action == "registered":
		return true, latest.Deposit, nil
	}
	if latest != nil || imported != nil ||
		s.state.ledgerImportBaseline == nil {
		return false, nil, nil
	}
	// A snapshot import writes its baselines only to the ledger's LedgerDB
	// set. The set keeps one baseline per credential, the one the latest
	// import wrote at its own slot, and certificates never change it, so a
	// baseline before the transaction's slot is the state the transaction
	// saw. One at or after it holds that block's effects or may have
	// replaced an earlier baseline, and is not used.
	baseline, err := s.state.ledgerImportBaseline(
		credentialTag, cred.Credential[:],
	)
	if err != nil {
		return false, nil, err
	}
	if baseline != nil && baseline.AddedSlot <= at {
		return true, baseline.Deposit, nil
	}
	return false, nil, nil
}

// poolStateBefore is the pool registration state immediately before a
// transaction body, for lcommon.PoolRegistrationDepositDue. That rule reads
// only PoolCurrentState and EpochForSlot; the embedded LedgerState is nil and
// any other query panics.
//
// The stored pool rows already include the transaction's own certificates
// and those of the transactions after it in its block, so only rows before
// storedBefore are read, and the certificates of the bodies applied before
// it in the block are replayed on top of them in apply order.
type poolStateBefore struct {
	lcommon.LedgerState
	ctx context.Context
	db  *database.Database
	// txn is the read every stored-state query shares, so they see one
	// snapshot. A database serving pools from a PoolSource reads its
	// committed state without it.
	txn *database.Txn
	// slot is the slot the transaction is validated at.
	slot uint64
	// storedBefore bounds the stored rows that precede the transaction.
	storedBefore uint64
	// preceding holds the bodies applied before the transaction's own body
	// that are not among the stored rows before storedBefore.
	preceding []lcommon.Transaction
	// stakeRegistration, when set, reports whether a stake credential is
	// registered before the transaction and the deposit its registration
	// recorded, in place of the stored registration rows: a database without
	// a metadata store holds none.
	stakeRegistration func(lcommon.Credential) (bool, *uint64, error)
	// ledgerImportBaseline, when set, returns a credential's import baseline
	// from the ledger's LedgerDB set, for a credential the stored rows hold
	// nothing for.
	ledgerImportBaseline func(
		credentialTag uint8,
		stakeKey []byte,
	) (*models.AccountImportRegistration, error)
}

// ledgerImportBaselines reads import baselines from the ledger's LedgerDB
// set, opening its read at the first lookup.
type ledgerImportBaselines struct {
	ls  *ledger.LedgerState
	ctx context.Context
	txn ledgerdb.Txn
}

func (l *ledgerImportBaselines) lookup(
	credentialTag uint8,
	stakeKey []byte,
) (*models.AccountImportRegistration, error) {
	ldb := l.ls.LedgerDB()
	if l.txn == nil {
		l.txn = ldb.BeginLedgerOnly(l.ctx, false)
		if l.txn == nil {
			return nil, errors.New("ledger transaction unavailable")
		}
	}
	return ldb.GetAccountImportRegistrationByCredential(
		l.ctx, credentialTag, stakeKey, l.txn,
	)
}

func (l *ledgerImportBaselines) close() {
	if l.txn != nil {
		l.txn.Release()
	}
}

// PoolCurrentState reports the pool's latest registration and the epoch of
// its pending retirement, as ledger.PoolLatestEvents resolves them, from the
// state before the transaction. PoolRegistered reads only whether the
// registration is present, so a placeholder certificate stands in for it.
func (s *poolStateBefore) PoolCurrentState(
	pkh lcommon.PoolKeyHash,
) (*lcommon.PoolRegistrationCertificate, *uint64, error) {
	history := &models.Pool{}
	// GetPools loads every registration and retirement. GetPool loads only
	// the newest of each, which hides the earlier rows once a row after
	// storedBefore is dropped.
	pools, err := s.db.GetPools(s.ctx, []lcommon.PoolKeyHash{pkh}, s.txn)
	if err != nil {
		return nil, nil, err
	}
	for _, pool := range pools {
		for _, reg := range pool.Registration {
			if reg.AddedSlot < s.storedBefore {
				history.Registration = append(history.Registration, reg)
			}
		}
		for _, ret := range pool.Retirement {
			if ret.AddedSlot < s.storedBefore {
				history.Retirement = append(history.Retirement, ret)
			}
		}
	}
	// Replayed rows sit at storedBefore, after every stored row kept above,
	// and their certificate IDs order them within it.
	var position uint
	for _, body := range s.preceding {
		if !body.IsValid() {
			continue
		}
		for _, cert := range body.Certificates() {
			position++
			switch c := cert.(type) {
			case *lcommon.PoolRegistrationCertificate:
				if c.Operator == pkh {
					history.Registration = append(
						history.Registration,
						models.PoolRegistration{
							AddedSlot:     s.storedBefore,
							CertificateID: position,
						},
					)
				}
			case *lcommon.PoolRetirementCertificate:
				if c.PoolKeyHash == pkh {
					history.Retirement = append(
						history.Retirement,
						models.PoolRetirement{
							AddedSlot:     s.storedBefore,
							CertificateID: position,
							Epoch:         c.Epoch,
						},
					)
				}
			}
		}
	}
	latest, retirementEpoch := ledger.PoolLatestEvents(history)
	if latest == nil {
		return nil, nil, nil
	}
	return &lcommon.PoolRegistrationCertificate{Operator: pkh},
		retirementEpoch, nil
}

// EpochForSlot returns the stored epoch holding slot.
func (s *poolStateBefore) EpochForSlot(slot uint64) (uint64, error) {
	epoch, err := s.db.GetEpochBySlot(slot, s.txn)
	if err != nil {
		return 0, err
	}
	if epoch == nil {
		return 0, fmt.Errorf("no epoch holds slot %d", slot)
	}
	return epoch.EpochId, nil
}

func (a *NodeAdapter) protocolParamsForSlot(
	ctx context.Context,
	slot uint64,
) (lcommon.ProtocolParameters, error) {
	return a.protocolParamsForSlotFrom(a.db(), ctx, slot)
}

func (a *NodeAdapter) protocolParamsForSlotFrom(
	db *database.Database,
	ctx context.Context,
	slot uint64,
) (lcommon.ProtocolParameters, error) {
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	epoch, err := db.GetEpochBySlot(slot, txn)
	if err != nil {
		return nil, err
	}
	if epoch == nil {
		pparams := a.ledgerState.GetCurrentPParams()
		if pparams == nil {
			return nil, ErrProtocolParamsUnavailable
		}
		return pparams, nil
	}
	era := eras.GetEraById(epoch.EraId)
	if era == nil {
		return nil, fmt.Errorf("unknown era ID %d", epoch.EraId)
	}
	pparams, err := db.GetPParams(
		epoch.EpochId,
		era.Id,
		era.DecodePParamsFunc,
		txn,
	)
	if err != nil {
		return nil, err
	}
	if pparams == nil {
		// GetPParams reports (nil, nil) when the era recorded no
		// protocol-parameter row. Byron is the era that does so by
		// construction — it has no parameter CBOR and no decoder — so this
		// carries the same sentinel as the no-epoch-row branch rather than
		// an untyped error a caller cannot distinguish.
		return nil, fmt.Errorf(
			"epoch %d era %d: %w",
			epoch.EpochId,
			era.Id,
			ErrProtocolParamsUnavailable,
		)
	}
	return pparams, nil
}

func (a *NodeAdapter) transactionBlockTime(
	tx models.Transaction,
) (int64, error) {
	blockTime, err := a.ledgerState.SlotToTime(tx.Slot)
	if err != nil {
		return 0, fmt.Errorf(
			"convert slot %d to block time for transaction %x: %w",
			tx.Slot,
			tx.Hash,
			err,
		)
	}
	return blockTime.Unix(), nil
}

func addressAmountsFromUtxo(
	utxo models.Utxo,
) []AddressAmountInfo {
	ret := make([]AddressAmountInfo, 0, len(utxo.Assets)+1)
	ret = append(ret, AddressAmountInfo{
		Unit:     "lovelace",
		Quantity: strconv.FormatUint(uint64(utxo.Amount), 10),
	})
	// Rows can arrive in storage order, which predates canonical ordering
	// on existing databases.
	assets := slices.Clone(utxo.Assets)
	models.SortAssetsCanonical(assets)
	for _, asset := range assets {
		ret = append(ret, AddressAmountInfo{
			Unit: hex.EncodeToString(asset.PolicyId) +
				hex.EncodeToString(asset.Name),
			Quantity: strconv.FormatUint(
				uint64(asset.Amount),
				10,
			),
		})
	}
	return ret
}

// lovelaceAmount lists only the lovelace of utxo. Blockfrost reads no native
// assets for a collateral input or a collateral return output (db-sync keeps
// the latter's assets only as a text description).
func lovelaceAmount(utxo models.Utxo) []AddressAmountInfo {
	return []AddressAmountInfo{{
		Unit:     "lovelace",
		Quantity: strconv.FormatUint(uint64(utxo.Amount), 10),
	}}
}

func optionalHexString(data []byte) *string {
	if len(data) == 0 {
		return nil
	}
	ret := hex.EncodeToString(data)
	return &ret
}

func bigIntString(v *big.Int) string {
	if v == nil {
		return "0"
	}
	return v.String()
}

// preAlonzoEvaluationError is the refusal for a transaction from an era
// without scripts to evaluate, or nil from Alonzo on.
func preAlonzoEvaluationError(txType uint) error {
	switch txType {
	case gledger.TxTypeByron:
		return fmt.Errorf(
			"%w: Byron transactions carry no scripts",
			ErrInvalidTransaction,
		)
	case gledger.TxTypeShelley, gledger.TxTypeAllegra, gledger.TxTypeMary:
		// Ogmios decodes from the newest era down, and Mary's format
		// accepts every Shelley and Allegra transaction, so it names
		// all three Mary.
		return &IncompatibleEraError{Era: "Mary"}
	}
	return nil
}
