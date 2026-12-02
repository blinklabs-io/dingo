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

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	dledger "github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	ouroboros_cbor "github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// BackfillPhase is the phase name used for the historical metadata
// backfill checkpoint.
const BackfillPhase = "metadata"

// DefaultBackfillBatchSize controls the maximum block window in one committed
// backfill transaction.
const DefaultBackfillBatchSize = 200

// DefaultBackfillBatchRows bounds queued metadata rows. Backfill also applies
// the limit while a transaction level is staged.
const DefaultBackfillBatchRows = 5000

// DefaultBackfillBatchBytes bounds estimated payload accumulated by one SQL
// transaction and the temporary row buffer. SQL transactions commit only at
// block boundaries, so one block can exceed the transaction estimate.
const DefaultBackfillBatchBytes int64 = 32 * 1024 * 1024

type backfillBatchSizer interface {
	Len() int
}

type backfillBatchByteSizer interface {
	EstimatedSizeBytes() int64
}

type backfillBatchLimitSetter interface {
	SetBackfillBatchLimitCallbacks(
		func() (int64, int),
		func(int64),
	)
}

// backfillRowBufferFull reports whether the queued metadata rows should be
// written into the open SQL transaction now. Only the queue counts: rows
// already written are in the transaction whether they went in one statement
// or many, so once a transaction is over its byte estimate, flushing after
// every transaction bounds nothing and only splits the multi-row inserts
// into per-transaction statements. Committing at the estimate is the
// caller's decision (backfillTransactionByteLimitReached).
func backfillRowBufferFull(acc database.BatchAccumulator) bool {
	if sizer, ok := acc.(backfillBatchSizer); ok &&
		sizer.Len() >= DefaultBackfillBatchRows {
		return true
	}
	sizer, ok := acc.(backfillBatchByteSizer)
	return ok && sizer.EstimatedSizeBytes() >= DefaultBackfillBatchBytes
}

func backfillTransactionByteLimitReached(
	flushedBytes int64,
	acc database.BatchAccumulator,
) bool {
	// A partial row flush clears the accumulator but not the SQL transaction.
	if flushedBytes >= DefaultBackfillBatchBytes {
		return true
	}
	sizer, ok := acc.(backfillBatchByteSizer)
	if !ok {
		return false
	}
	return sizer.EstimatedSizeBytes() >= DefaultBackfillBatchBytes-flushedBytes
}

// BackfillProgress is emitted with interval counters during metadata backfill.
type BackfillProgress struct {
	Slot            uint64
	TipSlot         uint64
	ProcessedBlocks int
	ProcessedTxs    int
	BlocksPerSecond float64
	ProgressPercent float64
	Stats           dbtypes.BackfillHotPathStats
}

// Backfill replays stored blocks to populate historical metadata.
// It is triggered automatically during Mithril sync when
// storageMode is "api".
type Backfill struct {
	db           *database.Database
	nodeCfg      *cardano.CardanoNodeConfig
	logger       *slog.Logger
	epochs       []models.Epoch
	pparamsCache map[uint64]lcommon.ProtocolParameters
	batchSize    int
	// batchTxnEstimatedBytes includes encoded blocks and rows already flushed
	// from the accumulator into the still-open SQL transaction.
	batchTxnEstimatedBytes int64
	// freshDatabaseBootstrap records the sync caller's state classification.
	// Mithril seeds a zero-slot checkpoint before import, so checkpoint
	// presence alone cannot tell a fresh bootstrap from a resumed backfill.
	freshDatabaseBootstrap bool
	// recoveryWindowBlocks overrides backfillCheckpointInterval as the number
	// of blocks after a (re)start that run consumed-input recovery. Zero uses
	// the default; tests set it to observe the boundary.
	recoveryWindowBlocks int
	// writeCheckpoint persists a checkpoint; tests replace it to inject
	// failures. Nil uses the metadata store.
	writeCheckpoint func(*models.BackfillCheckpoint) error
	// decodeWorkers overrides the number of goroutines IndexBlocks decodes
	// blocks on. Zero sizes it from GOMAXPROCS; tests set it to observe the
	// workers independently of the host.
	decodeWorkers  int
	computeOffsets func(
		uint64,
		[]byte,
		[]byte,
		gledger.Block,
	) (*database.BlockIngestionResult, error)
	// prefetchInputs is replaced by tests that need to observe read-ahead.
	prefetchInputs func(context.Context, []models.UtxoId) error

	// Running state tracked across blocks.
	currentPParams lcommon.ProtocolParameters
	currentEraId   uint
	lastEpochId    uint64
	runningNonce   []byte
	computeNonces  bool
	epochIdx       int // moving index into epochs for O(1) lookup

	// immutableUtxoOffsetsTipSlot is the highest slot for which the Mithril
	// immutable-copy phase already persisted produced-UTxO offset references.
	// Blocks at or below this slot have their per-block produced-UTxO blob
	// writes elided. Zero is a legitimate "no skip" value when explicitly set.
	immutableUtxoOffsetsTipSlot uint64
	// immutableUtxoOffsetsTipSet records whether the threshold above was
	// provided by a caller (true) or should be auto-detected at Run() time
	// (false). This distinguishes "caller explicitly disabled skipping with
	// SetImmutableUtxoOffsetsTipSlot(0)" from "caller did not configure the
	// field; auto-detect from the sync-state key".
	immutableUtxoOffsetsTipSet bool

	// endSlot optionally bounds historical metadata replay. Mithril imports
	// use the stable ledger-state anchor here so blocks from the artifact's
	// volatile suffix are left for the normal validating ledger pipeline.
	// When unset, Run falls back to the recorded anchor.
	endSlot    uint64
	endSlotSet bool
	// useRunningTotalsFinalization is enabled only by the Mithril API import
	// path, whose preceding ledger-state import established a complete live
	// UTxO running total. Ordinary API backfill may start from a database that
	// never had that invariant, so it retains the authoritative rebuild.
	useRunningTotalsFinalization bool

	// Counters surfaced in the completion log to make the optimisation
	// observable.
	skippedBlocks   uint64
	skippedUtxoRefs uint64

	// delegatorInactivityEnabled mirrors the operator's CIP-0163
	// DelegatorInactivityEnabled setting. It gates the CIP-0163
	// account_withdrawal_witness write the same way the live-apply path does
	// (ledger/delta.go): !delegatorInactivityEnabled skips the write.
	//
	// The zero value (false, skip) is NOT a safety guarantee about this
	// path's callers -- it is just what "unset" happens to mean. The IndexerDB
	// writer calls SetDelegatorInactivityEnabled explicitly with the node's
	// setting, which can be true. A future caller that skips
	// SetDelegatorInactivityEnabled and relies on this default would silently
	// drop withdrawal-witness rows if the gate happens to be on for it --
	// always call the setter explicitly rather than assuming the default is
	// safe for a new call site.
	delegatorInactivityEnabled bool
	// delegatorInactivity is the CIP-0163 window in epochs, used when
	// IndexBlocks renews the expirations of witnessed accounts.
	delegatorInactivity uint64
	// witnessed collects the accounts the blocks of one IndexBlocks call
	// witness; it is nil outside that call.
	witnessed *witnessedAccounts

	onProgress func(BackfillProgress)

	// indexPrimed is set once IndexBlocks has rebuilt the running state for
	// the chain position it continues from; indexBatches counts the batches
	// written since.
	indexPrimed bool
	// indexChainStart marks that the next block indexed is the first of the
	// chain, which the ledger records as a nonce checkpoint although no epoch
	// boundary precedes it.
	indexChainStart bool
	// debitWithdrawals makes the replayed withdrawals of IndexBlocks debit
	// account reward balances; the history backfill leaves it false and keeps
	// the imported balances.
	debitWithdrawals bool
	// indexedTxs counts the transaction bodies applied since IndexBlocks
	// last reset it.
	indexedTxs   uint64
	indexBatches int

	// closures reads the certified endorser blocks IndexBlocks applies with
	// their certifying ranking blocks. Nil reads them through db.
	closures dledger.CertifiedClosureSource

	// Protocol-parameter resolution state. resolveNext indexes the first
	// epoch in epochs not resolved yet; resolvePP and resolveEraId are the
	// parameters and era of the last resolved epoch.
	resolveStarted bool
	resolveNext    int
	resolvePP      lcommon.ProtocolParameters
	resolveEraId   uint
	resolveQuorum  int
	// pparamsAdoptFromEpoch is the first epoch whose recorded pparams row is
	// kept rather than derived: the epoch before the Mithril anchor's.
	pparamsAdoptFromEpoch uint64
}

// NewBackfill creates a new Backfill instance.
func NewBackfill(
	db *database.Database,
	nodeCfg *cardano.CardanoNodeConfig,
	logger *slog.Logger,
) *Backfill {
	return &Backfill{
		db:            db,
		nodeCfg:       nodeCfg,
		logger:        logger,
		batchSize:     DefaultBackfillBatchSize,
		computeNonces: nodeCfg != nil,
	}
}

// SetDelegatorInactivityEnabled reports the operator's CIP-0163
// DelegatorInactivityEnabled setting so the account_withdrawal_witness write
// is gated identically to the live-apply path (ledger/delta.go). Every caller
// of this path must call this with the real config value -- see the
// delegatorInactivityEnabled field doc for why the zero-value default must
// never be assumed safe for a new call site.
func (b *Backfill) SetDelegatorInactivityEnabled(enabled bool) {
	b.delegatorInactivityEnabled = enabled
}

// SetFreshDatabaseBootstrap enables the monotonic replay fast path when the
// caller has classified this run as a bootstrap of an empty database. Resume
// callers must leave it false so interrupted batches retain consumed-input
// recovery.
func (b *Backfill) SetFreshDatabaseBootstrap(enabled bool) {
	b.freshDatabaseBootstrap = enabled
}

// SetDelegatorInactivityWindow sets the CIP-0163 inactivity window in epochs
// IndexBlocks renews witnessed accounts' expirations by.
func (b *Backfill) SetDelegatorInactivityWindow(epochs uint64) {
	b.delegatorInactivity = epochs
}

// SetBatchSize overrides the number of processed blocks accumulated before
// deferred metadata rows are flushed.
func (b *Backfill) SetBatchSize(size int) error {
	if size <= 0 {
		return fmt.Errorf("backfill batch size must be positive: %d", size)
	}
	b.batchSize = size
	return nil
}

// DisableNonceComputation skips historical block nonce reconstruction. The
// backfill otherwise writes one block_nonce row per replayed block, which the
// Blockfrost epoch and pool block lists read, so only a caller that does not
// serve those lists should disable it.
func (b *Backfill) DisableNonceComputation() {
	b.computeNonces = false
}

// SetProgressFunc registers a callback for interval backfill counters.
func (b *Backfill) SetProgressFunc(onProgress func(BackfillProgress)) {
	b.onProgress = onProgress
}

// SetImmutableUtxoOffsetsTipSlot informs the backfill that produced-UTxO
// offset references have already been persisted by the Mithril immutable-copy
// phase for every block at or below the given slot. The backfill will then
// elide the redundant blob writes for those blocks. Passing 0 explicitly
// disables the optimisation (every block will write offsets even when a
// matching sync-state marker exists). Calls take effect at Run() entry and
// suppress the auto-detect from the sync-state key. Has no effect if invoked
// after Run has started.
func (b *Backfill) SetImmutableUtxoOffsetsTipSlot(slot uint64) {
	b.immutableUtxoOffsetsTipSlot = slot
	b.immutableUtxoOffsetsTipSet = true
}

// SetEndSlot limits backfill to blocks at or below slot. The checkpoint is
// completed at that boundary; later blocks are intentionally handled by the
// normal ledger replay path. Without it, Run stops at the recorded Mithril
// ledger anchor (the mithril_ledger_slot sync-state key) when one exists.
func (b *Backfill) SetEndSlot(slot uint64) {
	b.endSlot = slot
	b.endSlotSet = true
}

// SetUseRunningTotalsFinalization enables the Mithril-only final aggregate
// merge. Callers must have populated reward_live_stake from a complete trusted
// ledger-state UTxO import before running historical backfill.
func (b *Backfill) SetUseRunningTotalsFinalization(enabled bool) {
	b.useRunningTotalsFinalization = enabled
}

// NeedsBackfill checks if there's an incomplete backfill checkpoint.
func (b *Backfill) NeedsBackfill() (bool, error) {
	cp, err := b.db.Metadata().GetBackfillCheckpoint(
		BackfillPhase, nil,
	)
	if err != nil {
		return false, fmt.Errorf(
			"checking backfill checkpoint: %w", err,
		)
	}
	return cp != nil && !cp.Completed, nil
}

// loadEpochs loads all epoch boundaries from the database.
func (b *Backfill) loadEpochs() error {
	epochs, err := b.db.GetEpochs(nil)
	if err != nil {
		return fmt.Errorf("loading epochs: %w", err)
	}
	b.epochs = epochs
	b.pparamsCache = make(map[uint64]lcommon.ProtocolParameters)
	return nil
}

func (b *Backfill) initializeFromFirstEpoch() {
	if len(b.epochs) == 0 {
		return
	}
	b.lastEpochId = b.epochs[0].EpochId
	b.currentEraId = b.epochs[0].EraId
	pp := b.getPParams(b.epochs[0].EpochId)
	if pp != nil {
		b.currentPParams = pp
	}
}

// slotToEpoch finds the epoch containing the given slot.
// Returns the epoch ID and era ID. If no epoch contains the
// slot, returns 0, 0.
//
// Uses a moving index (epochIdx) that advances forward as
// blocks arrive in slot order, giving O(1) amortized lookup.
// Falls back to reverse scan for out-of-order lookups.
func (b *Backfill) slotToEpoch(
	slot uint64,
) (epochId uint64, eraId uint) {
	n := len(b.epochs)
	if n == 0 {
		return 0, 0
	}
	// Try advancing the moving index forward
	for b.epochIdx < n-1 &&
		slot >= b.epochs[b.epochIdx+1].StartSlot {
		b.epochIdx++
	}
	ep := &b.epochs[b.epochIdx]
	if slot >= ep.StartSlot {
		return ep.EpochId, ep.EraId
	}
	// Fallback: reverse scan for out-of-order lookups
	for i := b.epochIdx - 1; i >= 0; i-- {
		ep = &b.epochs[i]
		if slot >= ep.StartSlot {
			b.epochIdx = i
			return ep.EpochId, ep.EraId
		}
	}
	return 0, 0
}

// updateQuorum returns the pparam update quorum from the
// shelley genesis config. Returns 0 if not available.
func (b *Backfill) updateQuorum() int {
	if b.nodeCfg == nil {
		return 0
	}
	sg := b.nodeCfg.ShelleyGenesis()
	if sg == nil {
		return 0
	}
	return sg.UpdateQuorum
}

// bootstrapEraChain walks through all eras from Shelley
// (era 1) up to and including targetEraId, calling each
// era's HardForkFunc in sequence. This is needed on
// networks like preview where the first epoch starts at a
// later era (e.g. Alonzo) and earlier eras were traversed
// at genesis.
func (b *Backfill) bootstrapEraChain(
	targetEraId uint,
) error {
	for _, era := range eras.Eras {
		if era.Id == 0 {
			continue // Skip Byron (no pparams)
		}
		if era.Id > targetEraId {
			break
		}
		if era.HardForkFunc == nil {
			continue
		}
		newPP, err := era.HardForkFunc(
			b.nodeCfg, b.currentPParams,
		)
		if err != nil {
			return fmt.Errorf(
				"bootstrap era %d (%s): %w",
				era.Id, era.Name, err,
			)
		}
		b.currentPParams = newPP
		b.currentEraId = era.Id
		b.logger.Info(
			"bootstrapped era pparams",
			"component", "backfill",
			"era", era.Name,
			"era_id", era.Id,
		)
	}
	return nil
}

// resolvePParamsThrough resolves the protocol parameters of every epoch up to
// and including targetEpoch that is not resolved yet, in epoch order, and
// caches them for replay. Each epoch follows the live rollover: the classic
// updates agreed for the boundary into it are enacted under the era they were
// proposed in, and then, when the epoch starts a new era, the hard fork
// translates the updated parameters (ledger/chainsync.go rollover steps 4 and
// 9). Replay stores an epoch's proposals as it goes, so an epoch is resolved
// only when replay reaches it; txn is the batch those proposals were written
// in, or nil before replay starts.
func (b *Backfill) resolvePParamsThrough(
	ctx context.Context,
	targetEpoch uint64,
	txn *database.Txn,
) error {
	if b.nodeCfg == nil {
		if !b.resolveStarted {
			b.resolveStarted = true
			b.logger.Warn(
				"no node config, skipping pparams resolution",
				"component", "backfill",
			)
		}
		return nil
	}
	if !b.resolveStarted {
		b.resolveStarted = true
		// On networks like preview, the first epoch may start at a later
		// era. Bootstrap through all intermediate eras to build the pparams
		// chain.
		if len(b.epochs) > 0 && b.epochs[0].EraId > 1 {
			if err := b.bootstrapEraChain(
				b.epochs[0].EraId,
			); err != nil {
				return fmt.Errorf(
					"bootstrapping era chain: %w", err,
				)
			}
		}
		b.resolvePP = b.currentPParams
		b.resolveEraId = b.currentEraId
		b.resolveQuorum = b.updateQuorum()
	}
	for ; b.resolveNext < len(b.epochs); b.resolveNext++ {
		ep := &b.epochs[b.resolveNext]
		if ep.EpochId > targetEpoch {
			break
		}
		if err := b.resolveEpochPParams(
			ctx,
			b.resolveNext == 0,
			ep,
			txn,
		); err != nil {
			return fmt.Errorf(
				"resolving pparams for epoch %d: %w",
				ep.EpochId, err,
			)
		}
	}
	return nil
}

func (b *Backfill) resolveEpochPParams(
	ctx context.Context,
	firstEpoch bool,
	ep *models.Epoch,
	txn *database.Txn,
) error {
	// The Mithril import records the parameters of its epoch and the one
	// before, which include governance-enacted changes derivation cannot
	// reproduce, and GetPParams prefers the newest row for an epoch, so those
	// epochs keep the recorded row. Earlier rows can only be ones backfill
	// derived, possibly by an older build, and are derived again.
	if ep.EpochId >= b.pparamsAdoptFromEpoch {
		stored, hasStored, err := b.storedEpochPParams(
			ep.EpochId, ep.EraId, txn,
		)
		if err != nil {
			return fmt.Errorf("reading stored pparams: %w", err)
		}
		if hasStored {
			b.resolvePP = stored
			b.resolveEraId = ep.EraId
			b.pparamsCache[ep.EpochId] = stored
			return nil
		}
	}
	if b.resolvePP != nil {
		sourceEra := eras.GetEraById(b.resolveEraId)
		if sourceEra != nil &&
			sourceEra.DecodePParamsUpdateFunc != nil &&
			sourceEra.PParamsUpdateFunc != nil {
			newPP, _, err := b.db.ComputeAndApplyPParamUpdates(
				ctx,
				ep.StartSlot, ep.EpochId,
				sourceEra.Id, b.resolveQuorum,
				b.resolvePP,
				sourceEra.DecodePParamsUpdateFunc,
				sourceEra.PParamsUpdateFunc, nil, txn,
			)
			if err != nil {
				return fmt.Errorf("applying pparam updates: %w", err)
			}
			b.resolvePP = newPP
		}
	}
	if ep.EraId != b.resolveEraId {
		era := eras.GetEraById(ep.EraId)
		if era != nil && era.HardForkFunc != nil {
			newPP, err := era.HardForkFunc(b.nodeCfg, b.resolvePP)
			if err != nil {
				return fmt.Errorf(
					"hard fork to era %d: %w", ep.EraId, err,
				)
			}
			if err := b.storeEpochPParams(ep, newPP, txn); err != nil {
				return err
			}
			b.resolvePP = newPP
		}
		b.resolveEraId = ep.EraId
	} else if firstEpoch && b.resolvePP != nil {
		if err := b.storeEpochPParams(ep, b.resolvePP, txn); err != nil {
			return err
		}
	}
	b.pparamsCache[ep.EpochId] = b.resolvePP
	return nil
}

func (b *Backfill) storeEpochPParams(
	ep *models.Epoch,
	pp lcommon.ProtocolParameters,
	txn *database.Txn,
) error {
	ppCbor, err := ouroboros_cbor.Encode(&pp)
	if err != nil {
		return fmt.Errorf("encode pparams for era %d: %w", ep.EraId, err)
	}
	if err := b.db.SetPParams(
		ppCbor, ep.StartSlot, ep.EpochId, ep.EraId, txn,
	); err != nil {
		return fmt.Errorf("store pparams: %w", err)
	}
	return nil
}

// storedEpochPParams returns the protocol parameters recorded for exactly
// epochID, if any.
func (b *Backfill) storedEpochPParams(
	epochID uint64,
	eraID uint,
	txn *database.Txn,
) (lcommon.ProtocolParameters, bool, error) {
	rows, err := b.db.GetPParamRows(epochID, eraID, txn)
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 || rows[0].Epoch != epochID {
		return nil, false, nil
	}
	era := eras.GetEraById(eraID)
	if era == nil || era.DecodePParamsFunc == nil {
		// Byron has no parameter decoder, and backfill derives none for it.
		return nil, false, nil
	}
	pp, err := era.DecodePParamsFunc(rows[0].Cbor)
	if err != nil {
		return nil, false, fmt.Errorf("decoding stored pparams: %w", err)
	}
	return pp, true, nil
}

func (b *Backfill) restoreImportedAccountsAtAnchor(
	ctx context.Context,
	anchor uint64,
) (int, error) {
	txn := b.db.Transaction(ctx, true)
	defer txn.Rollback() //nolint:errcheck
	restored, err := b.restoreImportedAccountsAtAnchorTxn(ctx, txn, anchor)
	if err != nil {
		return 0, err
	}
	if err := txn.Commit(); err != nil {
		return 0, err
	}
	return restored, nil
}

// restoreImportedAccountsAtAnchorTxn restores inside txn, which the caller
// commits.
func (b *Backfill) restoreImportedAccountsAtAnchorTxn(
	ctx context.Context,
	txn *database.Txn,
	anchor uint64,
) (int, error) {
	var protocolMajor uint
	if b.currentEraId >= conway.EraIdConway {
		params, ok := b.currentPParams.(lcommon.PoolRuleProtocolParameters)
		if !ok {
			return 0, errors.New(
				"snapshot anchor protocol version is unavailable",
			)
		}
		protocolMajor = params.ProtocolMajorVersion()
	}
	restored, err := b.db.RestoreImportedAccountStates(ctx, anchor, txn)
	if err != nil {
		return 0, err
	}
	if protocolMajor >= lcommon.ProtocolVersionPlomin {
		// Historical replay lacks the PV10 reverse-set rebuild. Restore both
		// directions before a later deregistration consumes that index; the
		// snapshot's forward state must already be authoritative.
		if err := b.db.ReconcileImportedDRepDelegations(
			ctx, anchor, txn,
		); err != nil {
			return 0, err
		}
	}
	return restored, nil
}

func (b *Backfill) processEpochBoundary(
	epochId uint64, eraId uint,
) {
	// Use cached pparams from resolvePParams if available
	if pp, ok := b.pparamsCache[epochId]; ok {
		b.currentPParams = pp
	}
	b.currentEraId = eraId
	b.lastEpochId = epochId
}

// recoverNonce loads the running nonce from the DB for resume.
// If the last block's nonce can't be found (e.g. previous run
// didn't compute nonces), nonce computation is disabled.
func (b *Backfill) recoverNonce(point ocommon.Point) {
	if !b.computeNonces {
		return
	}
	// Byron era: nonce starts as nil
	_, eraId := b.slotToEpoch(point.Slot)
	if eraId == 0 {
		return
	}
	nonce, err := b.db.GetBlockNonce(point, nil)
	if err != nil || len(nonce) == 0 {
		b.logger.Warn(
			"no stored nonce for resume point, "+
				"disabling nonce computation",
			"component", "backfill",
			"slot", point.Slot,
		)
		b.computeNonces = false
		return
	}
	b.runningNonce = nonce
}

// computeBlockNonce calculates and stores the VRF rolling
// nonce for the given block. Updates b.runningNonce.
// isCheckpoint should be true for the first block in each
// epoch (must be computed before processEpochBoundary
// updates lastEpochId). The row is queued in acc and written
// by FlushBatch; the running nonce is held in memory, so
// nothing reads it back from the database within a batch.
func (b *Backfill) computeBlockNonce(
	parsedBlock gledger.Block,
	point ocommon.Point,
	eraId uint,
	isCheckpoint bool,
	acc database.BatchAccumulator,
	txn *database.Txn,
) error {
	if !b.computeNonces {
		return nil
	}
	era := eras.GetEraById(eraId)
	if era == nil || era.CalculateEtaVFunc == nil {
		return nil
	}
	nonce, err := era.CalculateEtaVFunc(
		b.nodeCfg, b.runningNonce, parsedBlock,
	)
	if err != nil {
		// Calculation failures are non-fatal: some eras or
		// early blocks may not support nonce computation.
		b.logger.Debug(
			"block nonce calculation failed",
			"component", "backfill",
			"slot", point.Slot,
			"error", err,
		)
		return nil
	}
	b.runningNonce = nonce

	if err := b.db.SetBlockNonceBatched(
		point.Hash, point.Slot,
		nonce, isCheckpoint, acc, txn,
	); err != nil {
		return fmt.Errorf(
			"storing block nonce at slot %d: %w",
			point.Slot, err,
		)
	}
	return nil
}

// getPParams returns cached pparams for the given epoch.
// Falls back to currentPParams if not in cache.
func (b *Backfill) getPParams(
	epochId uint64,
) lcommon.ProtocolParameters {
	if pp, ok := b.pparamsCache[epochId]; ok {
		return pp
	}
	// Not in cache: use current pparams and cache it
	b.pparamsCache[epochId] = b.currentPParams
	return b.currentPParams
}

// blockEraParams returns the era and protocol parameters that apply to a
// block of blockEraId in epoch epochId, which is recorded as era eraId. A
// block of the previous era in an epoch recorded with its successor takes the
// parameters of its own era's last epoch, as transaction validation does.
func (b *Backfill) blockEraParams(
	epochId uint64,
	eraId, blockEraId uint,
) (uint, lcommon.ProtocolParameters) {
	if prev, ok := dledger.PreviousEraEpoch(
		b.epochs, epochId, eraId, blockEraId,
	); ok {
		if pp, cached := b.pparamsCache[prev.EpochId]; cached {
			return prev.EraId, pp
		}
	}
	return eraId, b.getPParams(epochId)
}

// calculateCertDeposits computes deposit amounts for each
// certificate in the transaction.
//
// An index is omitted whenever the deposit cannot be computed -- no protocol
// parameters, an era with no CertDepositFunc, ErrIncompatibleProtocolParams,
// or any other calculation failure. Omission is the wire for "unknown": the
// store records NULL for an absent index rather than an authoritative zero,
// so a later legacy stake deregistration falls back to the current KeyDeposit
// in UtxoValidateValueNotConservedUtxo instead of being refunded zero. Do not
// "fix" a missing entry by inserting 0 here.
func (b *Backfill) calculateCertDeposits(
	tx lcommon.Transaction,
	eraId uint,
	pp lcommon.ProtocolParameters,
) map[int]uint64 {
	certs := tx.Certificates()
	certDeposits := make(map[int]uint64, len(certs))
	if pp == nil {
		return certDeposits
	}
	era := eras.GetEraById(eraId)
	if era == nil || era.CertDepositFunc == nil {
		return certDeposits
	}
	for i, cert := range certs {
		deposit, err := era.CertDepositFunc(cert, pp)
		if err != nil {
			if errors.Is(
				err, eras.ErrIncompatibleProtocolParams,
			) {
				continue
			}
			b.logger.Debug(
				"cert deposit calculation failed",
				"component", "backfill",
				"cert_index", i,
				"error", err,
			)
			continue
		}
		certDeposits[i] = deposit
	}
	return certDeposits
}

func backfillConwayProtocolParameters(
	pp lcommon.ProtocolParameters,
) *conway.ConwayProtocolParameters {
	switch p := pp.(type) {
	case *conway.ConwayProtocolParameters:
		if p != nil {
			return p
		}
	case *dijkstra.DijkstraProtocolParameters:
		if p != nil {
			return &p.ConwayProtocolParameters
		}
	}
	return nil
}

// resetDormancyBeforeCertificates applies a valid level's proposal-induced
// dormancy reset before its certificates are stored, where ledger/delta.go
// does, so a PV9 DRep registration or update in the same transaction is
// dated against the reset count.
func (b *Backfill) resetDormancyBeforeCertificates(
	ctx context.Context,
	tx lcommon.Transaction,
	point ocommon.Point,
	txn *database.Txn,
) error {
	if !tx.IsValid() {
		return nil
	}
	if err := governance.ResetDormantDRepExpiryBeforeCertificates(
		ctx, tx, point, dbadapter.New(b.db), dbadapter.Txn(txn),
	); err != nil {
		return fmt.Errorf("resetting DRep dormancy at slot %d: %w", point.Slot, err)
	}
	return nil
}

// processBlockGovernanceLevel applies tx's governance effects as the ledger
// does (ledger/delta.go). The replay starts at genesis, so nothing supplies
// the proposals, votes or DRep expiries ahead of it.
func (b *Backfill) processBlockGovernanceLevel(
	ctx context.Context,
	tx lcommon.Transaction,
	point ocommon.Point,
	txIndex uint32,
	epochId uint64,
	pp lcommon.ProtocolParameters,
	txn *database.Txn,
) error {
	if !tx.IsValid() {
		return nil
	}
	if !governance.TransactionHasGovernanceEffects(tx) {
		return nil
	}
	conwayPP := backfillConwayProtocolParameters(pp)
	if conwayPP == nil && governance.TransactionRequiresConwayParameters(tx) {
		return errors.New(
			"missing Conway protocol parameters for governance replay",
		)
	}
	var proposalLifetime, drepInactivity uint64
	if conwayPP != nil {
		proposalLifetime = conwayPP.GovActionValidityPeriod
		drepInactivity = conwayPP.DRepInactivityPeriod
	}
	var protocolMajor uint64
	if versioned, ok := pp.(lcommon.PoolRuleProtocolParameters); ok {
		protocolMajor = uint64(versioned.ProtocolMajorVersion())
	}
	// The replay indexes only blocks the chain accepted, so the era's
	// proposal rule is not re-applied: refusing a proposal the chain holds
	// would stall the indexer on it.
	validated := true
	if err := governance.ProcessTransactionEffects(
		ctx,
		tx,
		point,
		txIndex,
		epochId,
		drepInactivity,
		proposalLifetime,
		protocolMajor,
		dbadapter.New(b.db),
		dbadapter.Txn(txn),
		pp,
		&validated,
	); err != nil {
		return fmt.Errorf("governance transaction effects: %w", err)
	}
	return nil
}

// backfillCheckpointInterval is the block count between periodic checkpoint
// saves. Batches committed since the last save are the only rows a restart can
// find beyond the recorded progress, so it also bounds consumed-input recovery.
// That bound holds only because a failed periodic save stops the run.
const backfillCheckpointInterval = 1000

func (b *Backfill) recoveryWindow() int {
	if b.recoveryWindowBlocks > 0 {
		return b.recoveryWindowBlocks
	}
	return backfillCheckpointInterval
}

// Run executes the backfill. Blocks until complete or context
// cancelled. Safe to call multiple times; uses checkpoints for
// resume.
func (b *Backfill) Run(ctx context.Context) error {
	// legacyProgress marks a checkpoint from a build that recorded progress
	// without block identity. Its committed rows are not bounded by the
	// checkpoint interval, so recovery cannot be narrowed for it.
	var legacyProgress bool
	cp, err := b.db.Metadata().GetBackfillCheckpoint(
		BackfillPhase, nil,
	)
	if err != nil {
		return fmt.Errorf("reading backfill checkpoint: %w", err)
	}
	if cp != nil {
		hasIndex := cp.LastIndexID != nil
		hasHash := len(cp.LastBlockHash) > 0
		if hasIndex != hasHash {
			return errors.New(
				"backfill checkpoint has incomplete block identity",
			)
		}
		if hasHash && len(cp.LastBlockHash) != 32 {
			return fmt.Errorf(
				"backfill checkpoint has invalid block hash length %d",
				len(cp.LastBlockHash),
			)
		}
		if !hasIndex && !cp.Completed {
			legacyProgress = true
		}
		if !hasIndex && cp.LastSlot > 0 && !cp.Completed {
			cp.LastSlot = 0
			cp.TotalSlots = 0
			cp.LastIndexID = nil
			cp.LastBlockHash = nil
			cp.UpdatedAt = time.Now()
			if err := b.db.Metadata().SetBackfillCheckpoint(cp, nil); err != nil {
				return fmt.Errorf(
					"resetting legacy backfill checkpoint: %w", err,
				)
			}
		}
		if cp.Completed && !hasIndex &&
			(cp.LastSlot != 0 || cp.TotalSlots != 0) {
			cp.LastSlot = 0
			cp.TotalSlots = 0
			cp.LastIndexID = nil
			cp.LastBlockHash = nil
			cp.UpdatedAt = time.Now()
			if err := b.db.Metadata().SetBackfillCheckpoint(cp, nil); err != nil {
				return fmt.Errorf(
					"clearing legacy completed backfill progress: %w", err,
				)
			}
		}
	}
	if cp != nil && cp.Completed {
		b.logger.Info(
			"backfill already completed",
			"component", "backfill",
		)
		return nil
	}

	// Auto-detect the immutable-copy offset tip once unless a caller already
	// configured it via SetImmutableUtxoOffsetsTipSlot. Explicitly-set
	// values (including 0) are honored; auto-detect only fills an
	// unconfigured field. This preserves the documented semantics that
	// SetImmutableUtxoOffsetsTipSlot(0) disables the optimisation.
	if !b.immutableUtxoOffsetsTipSet {
		if slot, ok, tipErr := ImmutableUtxoOffsetsTipSlot(b.db); tipErr != nil {
			b.logger.Warn(
				"failed to read immutable UTxO offset tip; "+
					"backfill will write all offsets",
				"component", "backfill",
				"error", tipErr,
			)
		} else if ok {
			b.immutableUtxoOffsetsTipSlot = slot
			b.logger.Info(
				"detected immutable UTxO offset tip; "+
					"redundant blob writes will be skipped below it",
				"component", "backfill",
				"immutable_utxo_offsets_tip_slot", slot,
			)
		}
		b.immutableUtxoOffsetsTipSet = true
	}

	// A cancelled ctx still reaches the nothing-to-backfill return below;
	// the iteration loop is where cancellation stops real work.
	tipBlocks, err := database.BlocksRecent(context.WithoutCancel(ctx), b.db, 1)
	if err != nil {
		return fmt.Errorf("reading chain tip: %w", err)
	}
	if len(tipBlocks) == 0 {
		b.logger.Info(
			"no blocks in blob store, nothing to backfill",
			"component", "backfill",
		)
		// A pre-seeded checkpoint (e.g. from `dingo mithril sync`
		// marking the backfill in-progress before any blocks are
		// written) would otherwise persist forever, leaving
		// NeedsBackfill() perpetually true on every subsequent
		// startup. Mark it complete so the empty-store case is
		// truly a no-op for resume purposes.
		if cp != nil && !cp.Completed {
			cp.Completed = true
			cp.UpdatedAt = time.Now()
			if err := b.db.Metadata().SetBackfillCheckpoint(
				cp, nil,
			); err != nil {
				return fmt.Errorf(
					"completing empty backfill checkpoint: %w",
					err,
				)
			}
		}
		return nil
	}
	tipSlot := tipBlocks[0].Slot
	endSlot, endSlotSet := b.endSlot, b.endSlotSet
	if !endSlotSet {
		// `dingo serve` resumes an interrupted Mithril API backfill without
		// an end slot. The blob store also holds the blocks after the ledger
		// anchor, and ledger replay applies those itself: a historical pass
		// over them would journal their withdrawals without the debit, and
		// replay would then skip the debit as already applied.
		anchor, anchorErr := b.db.ImportedLedgerStateBoundarySlotStrict(nil)
		if anchorErr != nil {
			return fmt.Errorf("reading Mithril ledger anchor: %w", anchorErr)
		}
		endSlot, endSlotSet = anchor, anchor > 0
	}
	tipBoundedByEndSlot := endSlotSet && endSlot < tipSlot
	if tipBoundedByEndSlot {
		tipSlot = endSlot
	}

	// Load epoch boundaries for slot-to-epoch mapping.
	if err := b.loadEpochs(); err != nil {
		return fmt.Errorf("loading epoch data: %w", err)
	}

	// Resolve protocol parameters through the epoch replay starts in. Later
	// epochs are resolved as replay reaches them, after the proposals of the
	// epoch before are stored.
	if endSlotSet {
		for i := range b.epochs {
			ep := &b.epochs[i]
			if endSlot >= ep.StartSlot &&
				endSlot < ep.StartSlot+uint64(ep.LengthInSlots) {
				if ep.EpochId > 0 {
					b.pparamsAdoptFromEpoch = ep.EpochId - 1
				}
				break
			}
		}
	}
	copyIndexID := func(value *uint64) *uint64 {
		if value == nil {
			return nil
		}
		ret := *value
		return &ret
	}
	var (
		resumePoint *ocommon.Point
		resumeIndex uint64
	)
	if cp != nil && cp.LastIndexID != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := *cp.LastIndexID
		point, err := b.canonicalCheckpointPoint(ctx, index)
		if err != nil {
			return fmt.Errorf(
				"resolving backfill checkpoint identity at index %d: %w",
				index, err,
			)
		}
		if point.Slot != cp.LastSlot ||
			!bytes.Equal(point.Hash, cp.LastBlockHash) {
			return fmt.Errorf(
				"backfill checkpoint identity at slot %d does not match canonical block",
				cp.LastSlot,
			)
		}
		if index == ^uint64(0) {
			return errors.New("backfill checkpoint index overflows resume position")
		}
		if point.Slot == ^uint64(0) {
			return errors.New("backfill checkpoint slot overflows resume position")
		}
		resumePoint = &point
		resumeIndex = index
	}
	var resolveThrough uint64
	if resumePoint != nil {
		resolveThrough, _ = b.slotToEpoch(resumePoint.Slot)
	} else if len(b.epochs) > 0 {
		resolveThrough = b.epochs[0].EpochId
	}
	if err := b.resolvePParamsThrough(ctx, resolveThrough, nil); err != nil {
		return fmt.Errorf(
			"resolving protocol parameters: %w", err,
		)
	}

	var (
		startSlot     uint64
		startIndex    = database.BlockInitialIndex
		previousBlock *ocommon.Point
	)
	now := time.Now()
	// Mithril pre-seeds a zero-slot checkpoint before importing a fresh
	// database, so the caller's bootstrap classification is also needed to
	// distinguish it from a resumed run. The consumed-input recovery
	// optimization is safe only for this monotonic replay. A batch commits
	// before its checkpoint is saved, so an interrupted run can leave committed
	// rows for at most one checkpoint interval beyond the recorded progress.
	// Those blocks are replayed with recovery; see recoveryWindowBlocks.
	isFreshStart := cp == nil ||
		(b.freshDatabaseBootstrap && resumePoint == nil)
	// The bootstrap classification applies only to the first attempt. A retry,
	// even before checkpoint progress, must run consumed-input recovery.
	b.freshDatabaseBootstrap = false
	if cp == nil {
		cp = &models.BackfillCheckpoint{
			Phase:      BackfillPhase,
			LastSlot:   0,
			TotalSlots: tipSlot,
			StartedAt:  now,
			UpdatedAt:  now,
		}
		if err := b.db.Metadata().SetBackfillCheckpoint(
			cp, nil,
		); err != nil {
			return fmt.Errorf(
				"creating backfill checkpoint: %w", err,
			)
		}
		b.logger.Info(
			"starting metadata backfill",
			"component", "backfill",
			"tip_slot", tipSlot,
			"batch_size", b.batchSize,
			"batch_row_limit", DefaultBackfillBatchRows,
			"batch_byte_limit", DefaultBackfillBatchBytes,
		)
		// Fresh start: reset epoch/era tracking to the
		// first epoch so processEpochBoundary doesn't
		// misinterpret the first block as an era change.
		b.initializeFromFirstEpoch()
	} else {
		cp.TotalSlots = tipSlot
		if resumePoint == nil {
			b.logger.Info(
				"reinitializing metadata backfill from first block",
				"component", "backfill",
				"tip_slot", tipSlot,
				"restart_from_first_block", true,
				"batch_size", b.batchSize,
				"batch_row_limit", DefaultBackfillBatchRows,
				"batch_byte_limit", DefaultBackfillBatchBytes,
			)
			b.initializeFromFirstEpoch()
		} else {
			startSlot = resumePoint.Slot + 1
			startIndex = resumeIndex + 1
			previousBlock = resumePoint
			b.logger.Info(
				"resuming metadata backfill",
				"component", "backfill",
				"resume_from_slot", cp.LastSlot,
				"tip_slot", tipSlot,
				"batch_size", b.batchSize,
				"batch_row_limit", DefaultBackfillBatchRows,
				"batch_byte_limit", DefaultBackfillBatchBytes,
			)
			// Recover running nonce from the exact processed point so a
			// same-slot fork cannot seed resumed nonce computation.
			b.recoverNonce(*resumePoint)

			// Set epoch tracking to resume point.
			epochId, eraId := b.slotToEpoch(cp.LastSlot)
			b.lastEpochId = epochId
			b.currentEraId = eraId
			pp := b.getPParams(epochId)
			if pp != nil {
				b.currentPParams = pp
			}
		}
	}

	var iteratorEndSlot *uint64
	if tipBoundedByEndSlot {
		iteratorEndSlot = &endSlot
	}
	it, err := b.db.CanonicalBlocksFromIndex(
		ctx, startIndex, previousBlock, iteratorEndSlot,
	)
	if err != nil {
		return fmt.Errorf("opening canonical block iterator: %w", err)
	}
	defer it.Close()
	readAhead := b.startBackfillReadAhead(ctx, it.NextRaw)
	defer readAhead.Close()

	// Keep one accumulator across multiple blocks. Queued rows can be drained
	// while the SQL transaction remains open; commits happen at complete-block
	// boundaries.
	b.batchTxnEstimatedBytes = 0
	acc := b.db.NewBatchAccumulator()
	if tracker, ok := acc.(interface{ EnableSizeTracking() }); ok {
		tracker.EnableSizeTracking()
	}
	if limiter, ok := acc.(backfillBatchLimitSetter); ok {
		limiter.SetBackfillBatchLimitCallbacks(
			func() (int64, int) {
				return DefaultBackfillBatchBytes, DefaultBackfillBatchRows
			},
			func(bytes int64) {
				b.batchTxnEstimatedBytes += bytes
			},
		)
	}
	var batchTxn *database.Txn
	defer func() {
		if batchTxn != nil {
			batchTxn.Release()
		}
	}()

	var (
		processedBlocks int
		processedTxs    int
		intervalStats   dbtypes.BackfillHotPathStats
		// batchBlockCount tracks blocks accumulated since the last flush.
		batchBlockCount int
		// committed identity is the latest block durably committed by a batch.
		committedSlot      = cp.LastSlot
		committedIndexID   = copyIndexID(cp.LastIndexID)
		committedBlockHash = append([]byte(nil), cp.LastBlockHash...)
		lastLogTime        = time.Now()
		startTime          = time.Now()
	)

	ensureBatchTxn := func() {
		if batchTxn == nil {
			batchTxn = b.db.Transaction(ctx, true)
		}
	}
	rollbackBatch := func() {
		if batchTxn != nil {
			_ = batchTxn.Rollback()
			batchTxn.Release()
			batchTxn = nil
		}
		acc.Reset()
		batchBlockCount = 0
		b.batchTxnEstimatedBytes = 0
	}
	// flushBatch writes deferred rows, commits the active transaction,
	// and releases the current batch window.
	flushBatch := func() error {
		if batchBlockCount == 0 {
			return nil
		}
		if batchTxn == nil {
			return errors.New("missing backfill batch transaction")
		}
		oldTxn := batchTxn
		flushStart := time.Now()
		if err := b.db.FlushBatch(acc, oldTxn); err != nil {
			return err
		}
		// Track deferred metadata batch write cost.
		intervalStats.FlushBatch += time.Since(flushStart)
		if err := oldTxn.Commit(); err != nil {
			return err
		}
		oldTxn.Release()
		committedSlot = cp.LastSlot
		committedIndexID = copyIndexID(cp.LastIndexID)
		committedBlockHash = append(
			committedBlockHash[:0], cp.LastBlockHash...,
		)
		acc.Reset()
		batchTxn = nil
		batchBlockCount = 0
		b.batchTxnEstimatedBytes = 0
		return nil
	}
	// saveCommittedCheckpoint avoids advancing resume state past rows
	// that are still buffered in the current uncommitted batch.
	saveCommittedCheckpoint := func() {
		rollbackBatch()
		currentSlot := cp.LastSlot
		currentIndexID := cp.LastIndexID
		currentBlockHash := cp.LastBlockHash
		cp.LastSlot = committedSlot
		cp.LastIndexID = copyIndexID(committedIndexID)
		cp.LastBlockHash = append([]byte(nil), committedBlockHash...)
		b.saveCheckpoint(cp)
		cp.LastSlot = currentSlot
		cp.LastIndexID = currentIndexID
		cp.LastBlockHash = currentBlockHash
	}

	for {
		if err := ctx.Err(); err != nil {
			// On cancellation, flush the current batch before recording
			// progress so resume does not skip buffered rows.
			if fErr := flushBatch(); fErr != nil {
				saveCommittedCheckpoint()
				return fmt.Errorf(
					"flushing backfill batch before cancellation: %w",
					fErr,
				)
			}
			b.saveCheckpoint(cp)
			return fmt.Errorf("cancelled: %w", err)
		}

		readResult, ok := <-readAhead.results
		if !ok {
			break
		}
		if readResult.err != nil {
			saveCommittedCheckpoint()
			if readResult.raw == nil {
				return fmt.Errorf("%s: %w", readResult.errStage, readResult.err)
			}
			return fmt.Errorf(
				"%s at slot %d: %w",
				readResult.errStage,
				readResult.raw.Slot,
				readResult.err,
			)
		}
		blk := readResult.raw
		parsedBlock := readResult.parsed
		intervalStats.BlockReadDecode += readResult.readDecode
		intervalStats.InputPrefetch += readResult.inputPrefetch
		// A slice length always fits uint64 on supported platforms.
		intervalStats.PrefetchedInputs += uint64(readResult.prefetchedInputs) //nolint:gosec
		intervalStats.Blocks++
		if blk.Slot > tipSlot {
			saveCommittedCheckpoint()
			return fmt.Errorf(
				"canonical block at slot %d exceeds backfill tip slot %d",
				blk.Slot, tipSlot,
			)
		}
		ensureBatchTxn()
		// Include the current block while its metadata is accumulated so row
		// flushes use only the remaining transaction byte budget.
		b.batchTxnEstimatedBytes += int64(len(blk.Cbor))

		epochId, eraId := b.slotToEpoch(blk.Slot)

		// Capture before processEpochBoundary updates
		// lastEpochId, so the first block in each epoch
		// is correctly marked as a nonce checkpoint.
		isNewEpoch := epochId != b.lastEpochId

		// Detect epoch boundary and update pparams
		if isNewEpoch {
			if err := b.resolvePParamsThrough(ctx, epochId, batchTxn); err != nil {
				saveCommittedCheckpoint()
				return fmt.Errorf(
					"resolving protocol parameters for epoch %d: %w",
					epochId, err,
				)
			}
			b.processEpochBoundary(epochId, eraId)
		}

		var blockTxCount int

		point := ocommon.NewPoint(
			blk.Slot, blk.Hash,
		)

		// The block at the end slot is the Mithril anchor, whose
		// block_nonce row the import seeded from the ledger state and
		// live sync resumes from, so replay must not rewrite it.
		if !endSlotSet || blk.Slot < endSlot {
			if nErr := b.computeBlockNonce(
				parsedBlock, point, eraId,
				isNewEpoch, acc, batchTxn,
			); nErr != nil {
				saveCommittedCheckpoint()
				return fmt.Errorf(
					"block nonce at slot %d: %w",
					blk.Slot, nErr,
				)
			}
		}

		txs := parsedBlock.Transactions()
		if len(txs) > 0 {
			txEraId, pp := b.blockEraParams(
				epochId, eraId, uint(parsedBlock.Era().Id),
			)
			offsetStart := time.Now()
			offsets, oErr := b.computeBlockOffsets(
				blk.Slot, blk.Hash, blk.Cbor, parsedBlock,
			)
			// Track CBOR offset discovery for txs and produced UTxOs.
			intervalStats.OffsetComputation += time.Since(offsetStart)
			if oErr != nil {
				saveCommittedCheckpoint()
				return fmt.Errorf(
					"computing offsets for block at slot %d: %w",
					blk.Slot, oErr,
				)
			}
			// Store transaction metadata into the shared batch
			// instead of committing once per block.
			if pErr := b.processBlockTxsBatched(
				ctx, txs, point, epochId, txEraId,
				pp, offsets, acc, batchTxn,
				&intervalStats,
				isFreshStart || (!legacyProgress &&
					processedBlocks >= b.recoveryWindow()),
			); pErr != nil {
				saveCommittedCheckpoint()
				return fmt.Errorf(
					"processing block at slot %d: %w",
					blk.Slot, pErr,
				)
			}
			blockTxCount = len(txs)
		}

		// Common tail: update progress for every block.
		processedTxs += blockTxCount
		cp.LastSlot = blk.Slot
		lastIndexID := blk.Index
		cp.LastIndexID = &lastIndexID
		cp.LastBlockHash = append(cp.LastBlockHash[:0], blk.Hash...)
		processedBlocks++
		batchBlockCount++

		// Commit after the configured block window or estimated payload limit.
		if batchBlockCount >= b.batchSize ||
			backfillTransactionByteLimitReached(
				b.batchTxnEstimatedBytes, acc,
			) {
			if err := flushBatch(); err != nil {
				saveCommittedCheckpoint()
				return fmt.Errorf(
					"flushing backfill batch: %w", err,
				)
			}
		}

		if processedBlocks%b.recoveryWindow() == 0 {
			// Periodic checkpoints must only record durable progress.
			// Flush any partial batch first so checkpoint safety does
			// not depend on the configured batch size dividing 1000.
			if err := flushBatch(); err != nil {
				saveCommittedCheckpoint()
				return fmt.Errorf(
					"flushing backfill batch before checkpoint: %w",
					err,
				)
			}
			checkpointStart := time.Now()
			// Continuing past a failed save would let committed rows run
			// beyond the recovery window of the next restart.
			if err := b.persistCheckpoint(cp); err != nil {
				return fmt.Errorf("saving backfill checkpoint: %w", err)
			}
			// Track checkpoint writes that make backfill resumable.
			intervalStats.CheckpointWrites += time.Since(checkpointStart)
		}
		b.maybeLogProgress(
			cp, processedBlocks, processedTxs,
			tipSlot, startSlot, startTime, &lastLogTime,
			&intervalStats, false,
		)
	}

	// Flush the final partial batch (may be < backfillBatchSize blocks).
	if err := flushBatch(); err != nil {
		saveCommittedCheckpoint()
		return fmt.Errorf("flushing final backfill batch: %w", err)
	}
	// Do not start the potentially expensive aggregate rebuild after a caller
	// has canceled the backfill. Re-check after it returns as well so callers
	// observe cancellation before the completion checkpoint is persisted.
	if err := ctx.Err(); err != nil {
		saveCommittedCheckpoint()
		return err
	}
	// Replay has reached the anchor, where the snapshot is the ledger state.
	// Restore before the rebuild, which attributes stake from account.pool.
	if endSlotSet {
		restored, err := b.restoreImportedAccountsAtAnchor(ctx, endSlot)
		if err != nil {
			saveCommittedCheckpoint()
			return fmt.Errorf(
				"restoring imported account state after backfill: %w",
				err,
			)
		}
		if restored > 0 {
			b.logger.Info(
				"restored imported account state at backfill anchor",
				"component", "backfill",
				"anchor_slot", endSlot,
				"accounts", restored,
			)
		}
	}
	var rebuildErr error
	if b.useRunningTotalsFinalization {
		// Historical replay keeps the imported running UTxO totals aligned as
		// it inserts and spends outputs. Merge the final account/delegation
		// state into those totals instead of scanning every live UTxO again.
		rebuildErr = b.db.RebuildRewardLiveStakeFromRunningTotals(
			ctx,
			tipSlot,
			nil,
		)
	} else {
		rebuildErr = b.db.RebuildRewardLiveStake(ctx, tipSlot, nil)
	}
	if err := rebuildErr; err != nil {
		saveCommittedCheckpoint()
		return fmt.Errorf(
			"rebuilding reward live stake after backfill: %w",
			err,
		)
	}
	if err := ctx.Err(); err != nil {
		saveCommittedCheckpoint()
		return err
	}
	b.maybeLogProgress(
		cp, processedBlocks, processedTxs,
		tipSlot, startSlot, startTime, &lastLogTime,
		&intervalStats, true,
	)

	cp.Completed = true
	cp.UpdatedAt = time.Now()
	if err := b.db.Metadata().SetBackfillCheckpoint(
		cp, nil,
	); err != nil {
		return fmt.Errorf(
			"saving final backfill checkpoint: %w", err,
		)
	}

	elapsed := time.Since(startTime)
	b.logger.Info(
		"metadata backfill complete",
		"component", "backfill",
		"blocks_processed", processedBlocks,
		"transactions_stored", processedTxs,
		"elapsed", elapsed.Round(time.Second),
		"batch_size", b.batchSize,
		"batch_row_limit", DefaultBackfillBatchRows,
		"batch_byte_limit", DefaultBackfillBatchBytes,
		"skipped_utxo_offset_block_writes", b.skippedBlocks,
		"skipped_utxo_offset_refs", b.skippedUtxoRefs,
	)
	return nil
}

func (b *Backfill) computeBlockOffsets(
	slot uint64,
	hash, blockCbor []byte,
	block gledger.Block,
) (*database.BlockIngestionResult, error) {
	if b.computeOffsets != nil {
		return b.computeOffsets(slot, hash, blockCbor, block)
	}
	return database.NewBlockIndexer(slot, hash).ComputeOffsets(
		blockCbor,
		block,
	)
}

// storedTransaction is a transaction of a block with the bodies it applies,
// in order, and the position its first body is stored at; the others follow
// it.
type storedTransaction struct {
	levels []lcommon.Transaction
	base   uint64
}

// storedTransactions returns the bodies txs apply and their stored
// positions: each nested body takes a position of its own, so the
// transactions after it move up.
func storedTransactions(
	txs []lcommon.Transaction,
) ([]storedTransaction, error) {
	ret := make([]storedTransaction, 0, len(txs))
	var storageIndexOffset uint64
	for txIndex, tx := range txs {
		levels := dledger.TransactionLevelsForApply(tx)
		childCount := uint64(len(levels)) - 1
		storageBaseIndex := uint64(txIndex) + storageIndexOffset
		storageParentIndex := storageBaseIndex + childCount
		if storageParentIndex > math.MaxUint32 {
			return nil, fmt.Errorf(
				"expanded transaction index out of range: %d",
				storageParentIndex,
			)
		}
		storageIndexOffset += childCount
		ret = append(ret, storedTransaction{
			levels: levels,
			base:   storageBaseIndex,
		})
	}
	return ret, nil
}

// processBlockTxsBatched stores transactions into an existing database
// transaction and flushes queued metadata rows as their batch fills.
func (b *Backfill) processBlockTxsBatched(
	ctx context.Context,
	txs []lcommon.Transaction,
	point ocommon.Point,
	epochId uint64,
	eraId uint,
	pp lcommon.ProtocolParameters,
	offsets *database.BlockIngestionResult,
	acc database.BatchAccumulator,
	txn *database.Txn,
	stats *dbtypes.BackfillHotPathStats,
	skipInputRecovery bool,
) error {
	return b.processPreparedBlockTxs(
		ctx, txs, nil, point, epochId, eraId, pp, offsets, acc, txn, stats,
		skipInputRecovery,
	)
}

// processPreparedBlockTxs is processBlockTxsBatched with the rows prepared
// for each body txs apply, in order; nil derives them in the write.
func (b *Backfill) processPreparedBlockTxs(
	ctx context.Context,
	txs []lcommon.Transaction,
	prepared []*database.PreparedTransaction,
	point ocommon.Point,
	epochId uint64,
	eraId uint,
	pp lcommon.ProtocolParameters,
	offsets *database.BlockIngestionResult,
	acc database.BatchAccumulator,
	txn *database.Txn,
	stats *dbtypes.BackfillHotPathStats,
	skipInputRecovery bool,
) error {
	opts := database.BatchedTxIngestOpts{
		SkipProducedUtxoOffsetWrites: b.immutableUtxoOffsetsTipSlot > 0 &&
			point.Slot <= b.immutableUtxoOffsetsTipSlot,
	}
	if opts.SkipProducedUtxoOffsetWrites {
		b.skippedBlocks++
	}
	stored, err := storedTransactions(txs)
	if err != nil {
		return err
	}
	var body int
	for txIndex, st := range stored {
		levels := st.levels
		b.noteWitnessed(epochId, levels)
		for levelIndex, level := range levels {
			storageIndex := st.base + uint64(levelIndex)
			var preparedLevel *database.PreparedTransaction
			if body < len(prepared) {
				preparedLevel = prepared[body]
			}
			body++
			updateEpoch, paramUpdates := level.ProtocolParameterUpdates()
			protocolMajor := uint64(0)
			if versioned, ok := pp.(lcommon.PoolRuleProtocolParameters); ok {
				protocolMajor = uint64(versioned.ProtocolMajorVersion())
			}
			if opts.SkipProducedUtxoOffsetWrites {
				b.skippedUtxoRefs += uint64(len(level.Produced()))
			}
			setTxStart := time.Now()
			b.indexedTxs++
			if err := b.resetDormancyBeforeCertificates(
				ctx, level, point, txn,
			); err != nil {
				return err
			}
			if err := b.db.SetTransactionBatchedWithOpts(
				ctx,
				level, point, uint32(storageIndex), //nolint:gosec
				updateEpoch, paramUpdates,
				b.calculateCertDeposits(level, eraId, pp), offsets, acc, txn,
				database.BatchedTxIngestOpts{
					SkipProducedUtxoOffsetWrites: opts.SkipProducedUtxoOffsetWrites,
					SkipConsumedInputRecovery:    skipInputRecovery,
					Stats:                        stats,
					SkipWithdrawalWitnessWrite:   !b.delegatorInactivityEnabled,
					HistoricalBackfill:           true,
					DebitWithdrawals:             b.debitWithdrawals,
					ProtocolMajor:                protocolMajor,
					Prepared:                     preparedLevel,
				},
			); err != nil {
				return fmt.Errorf(
					"storing transaction body %d at slot %d tx %d: %w",
					levelIndex,
					point.Slot,
					txIndex,
					err,
				)
			}
			if stats != nil {
				stats.SetTransactionBatched += time.Since(setTxStart)
			}
			if err := b.creditDirectDeposits(
				ctx, level, point.Slot, txn,
			); err != nil {
				return fmt.Errorf(
					"direct deposits at slot %d tx %d body %d: %w",
					point.Slot,
					txIndex,
					levelIndex,
					err,
				)
			}
			if err := b.processBlockGovernanceLevel(
				ctx,
				level,
				point,
				uint32(storageIndex), //nolint:gosec
				epochId,
				pp,
				txn,
			); err != nil {
				return fmt.Errorf(
					"governance at slot %d tx %d body %d: %w",
					point.Slot,
					txIndex,
					levelIndex,
					err,
				)
			}
			if backfillRowBufferFull(acc) {
				flushStart := time.Now()
				if sizer, ok := acc.(backfillBatchByteSizer); ok {
					b.batchTxnEstimatedBytes += sizer.EstimatedSizeBytes()
				}
				if err := b.db.FlushBatch(acc, txn); err != nil {
					return fmt.Errorf(
						"flushing metadata rows at slot %d tx %d body %d: %w",
						point.Slot,
						txIndex,
						levelIndex,
						err,
					)
				}
				if stats != nil {
					stats.FlushBatch += time.Since(flushStart)
				}
			}
		}
	}
	return nil
}

// creditDirectDeposits credits the reward accounts a Dijkstra transaction body,
// of a ranking block or of a certified closure, deposits to, directly after
// the body's certificates were stored and before the next body's withdrawals,
// as the ledger orders them. The credit is then in the IndexerDB for an
// account the same segment registers, which the writer's replay of the
// ledger's reward credits cannot reach before the blocks are indexed. The
// journal key makes a credit the replay already applied a no-op.
//
// Nothing is credited unless withdrawals debit: a replay that leaves balances
// to an imported snapshot leaves its credits to the snapshot too.
func (b *Backfill) creditDirectDeposits(
	ctx context.Context,
	level lcommon.Transaction,
	slot uint64,
	txn *database.Txn,
) error {
	if !b.debitWithdrawals {
		return nil
	}
	return dledger.ApplyDijkstraDirectDeposits(
		ctx, dbadapter.New(b.db), level, slot, dbadapter.Txn(txn),
	)
}

// persistCheckpoint writes the current backfill progress.
func (b *Backfill) persistCheckpoint(cp *models.BackfillCheckpoint) error {
	cp.UpdatedAt = time.Now()
	if b.writeCheckpoint != nil {
		return b.writeCheckpoint(cp)
	}
	return b.db.Metadata().SetBackfillCheckpoint(cp, nil)
}

// saveCheckpoint persists the current backfill progress on paths that are
// already returning, where a failed write is only logged.
func (b *Backfill) saveCheckpoint(cp *models.BackfillCheckpoint) {
	if err := b.persistCheckpoint(cp); err != nil {
		b.logger.Warn(
			"failed to save backfill checkpoint",
			"component", "backfill",
			"error", err,
		)
	}
}

// maybeLogProgress logs backfill progress with rate and ETA,
// throttled to at most once every 10 seconds unless force is true.
func (b *Backfill) maybeLogProgress(
	cp *models.BackfillCheckpoint,
	processedBlocks int,
	processedTxs int,
	tipSlot uint64,
	startSlot uint64,
	startTime time.Time,
	lastLogTime *time.Time,
	stats *dbtypes.BackfillHotPathStats,
	force bool,
) {
	now := time.Now()
	if !force && now.Sub(*lastLogTime) < 10*time.Second {
		return
	}
	*lastLogTime = now

	elapsed := now.Sub(startTime)
	blocksPerSec := float64(processedBlocks) / elapsed.Seconds()
	var pct float64
	if tipSlot > 0 {
		pct = float64(cp.LastSlot) / float64(tipSlot) * 100
	}

	attrs := []any{
		"component", "backfill",
		"slot", cp.LastSlot,
		"blocks", processedBlocks,
		"transactions", processedTxs,
		"blocks_per_sec", fmt.Sprintf("%.0f", blocksPerSec),
		"progress", fmt.Sprintf("%.1f%%", pct),
	}
	if stats != nil {
		attrs = appendBackfillStatsAttrs(attrs, *stats)
		if b.onProgress != nil {
			b.onProgress(BackfillProgress{
				Slot:            cp.LastSlot,
				TipSlot:         tipSlot,
				ProcessedBlocks: processedBlocks,
				ProcessedTxs:    processedTxs,
				BlocksPerSecond: blocksPerSec,
				ProgressPercent: pct,
				Stats:           *stats,
			})
		}
		stats.Reset()
	}

	slotsProcessed := cp.LastSlot - startSlot
	if blocksPerSec > 0 && slotsProcessed > 0 &&
		cp.LastSlot < tipSlot {
		remainingSlots := float64(tipSlot - cp.LastSlot)
		remainingBlocks := remainingSlots *
			float64(processedBlocks) /
			float64(slotsProcessed)
		if remainingBlocks > 0 {
			etaSec := remainingBlocks / blocksPerSec
			eta := time.Duration(etaSec) * time.Second
			attrs = append(
				attrs, "eta", eta.Round(time.Second),
			)
		}
	}

	b.logger.Info("backfill progress", attrs...)
}

// appendBackfillStatsAttrs adds interval hot-path counters to progress logs.
func appendBackfillStatsAttrs(
	attrs []any,
	stats dbtypes.BackfillHotPathStats,
) []any {
	return append(
		attrs,
		"interval_blocks",
		stats.Blocks,
		"interval_txs",
		stats.Txs,
		"interval_utxos",
		stats.Utxos,
		"interval_input_refs",
		stats.InputRefs,
		"blob_tx_offset_writes",
		stats.BlobTxOffsetWrites,
		"blob_utxo_offset_writes",
		stats.BlobUtxoOffsetWrites,
		"skipped_utxo_offsets",
		stats.SkippedUtxoOffsets,
		"prefetched_inputs",
		stats.PrefetchedInputs,
		"address_txs",
		stats.AddressTxs,
		"witnesses",
		stats.Witnesses,
		"witness_scripts",
		stats.WitnessScripts,
		"scripts",
		stats.Scripts,
		"plutus_data",
		stats.PlutusData,
		"redeemers",
		stats.Redeemers,
		"utxo_spends",
		stats.UtxoSpends,
		"collateral_returns",
		stats.CollateralRets,
		"certificates",
		stats.Certificates,
		"metadata_labels",
		stats.MetadataLabels,
		"pparam_updates",
		stats.PParamUpdates,
		"block_read_decode_ms",
		stats.BlockReadDecode.Milliseconds(),
		"input_prefetch_ms",
		stats.InputPrefetch.Milliseconds(),
		"offset_compute_ms",
		stats.OffsetComputation.Milliseconds(),
		"blob_offset_write_ms",
		stats.BlobOffsetWrites.Milliseconds(),
		"set_transaction_batched_ms",
		stats.SetTransactionBatched.Milliseconds(),
		"consumed_input_recovery_ms",
		stats.ConsumedInputRecovery.Milliseconds(),
		"utxo_address_lookup_ms",
		stats.UtxoAddressLookup.Milliseconds(),
		"address_index_ms",
		stats.AddressIndex.Milliseconds(),
		"flush_batch_ms",
		stats.FlushBatch.Milliseconds(),
		"checkpoint_write_ms",
		stats.CheckpointWrites.Milliseconds(),
	)
}

// canonicalCheckpointPoint resolves the canonical block point stored at index.
func (b *Backfill) canonicalCheckpointPoint(
	ctx context.Context,
	index uint64,
) (ocommon.Point, error) {
	var point ocommon.Point
	err := b.db.BlobTxn(false).Do(func(txn *database.Txn) error {
		var identityErr error
		point, identityErr = database.CanonicalBlockIdentityAtIndexTxn(
			ctx, txn, index,
		)
		return identityErr
	})
	return point, err
}
