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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/indexer"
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

// backfillRowBufferFull reports whether the queued metadata rows should be
// written into the open SQL transaction now. Only the queue counts: rows
// already written are in the transaction whether they went in one statement
// or many, so once a transaction is over its byte estimate, flushing after
// every transaction bounds nothing and only splits the multi-row inserts
// into per-transaction statements. Committing at the estimate is the
// caller's decision.
func backfillRowBufferFull(acc database.BatchAccumulator) bool {
	if sizer, ok := acc.(backfillBatchSizer); ok &&
		sizer.Len() >= DefaultBackfillBatchRows {
		return true
	}
	sizer, ok := acc.(backfillBatchByteSizer)
	return ok && sizer.EstimatedSizeBytes() >= DefaultBackfillBatchBytes
}

// Backfill is the row indexer of the IndexerDB writer: IndexBlocks replays
// canonical blocks from genesis into transaction, account, governance and
// nonce rows.
type Backfill struct {
	db           *database.Database
	nodeCfg      *cardano.CardanoNodeConfig
	logger       *slog.Logger
	epochs       []models.Epoch
	pparamsCache map[uint64]lcommon.ProtocolParameters
	// batchTxnEstimatedBytes includes encoded blocks and rows already flushed
	// from the accumulator into the still-open SQL transaction.
	batchTxnEstimatedBytes int64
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

	// Running state tracked across blocks.
	currentPParams lcommon.ProtocolParameters
	currentEraId   uint
	lastEpochId    uint64
	runningNonce   []byte
	computeNonces  bool
	epochIdx       int // moving index into epochs for O(1) lookup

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

	// indexPrimed is set once IndexBlocks has rebuilt the running state for
	// the chain position it continues from; indexBatches counts the batches
	// written since.
	indexPrimed bool
	// indexChainStart marks that the next block indexed is the first of the
	// chain, which the ledger records as a nonce checkpoint although no epoch
	// boundary precedes it.
	indexChainStart bool
	// debitWithdrawals makes the replayed withdrawals of IndexBlocks debit
	// account reward balances. Unset, replayed withdrawals leave balances
	// untouched.
	debitWithdrawals      bool
	foldWithdrawalCredits indexer.WithdrawalCreditFolder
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

// SetDelegatorInactivityWindow sets the CIP-0163 inactivity window in epochs
// IndexBlocks renews witnessed accounts' expirations by.
func (b *Backfill) SetDelegatorInactivityWindow(epochs uint64) {
	b.delegatorInactivity = epochs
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
	// A row recorded for exactly this epoch, such as one the Mithril import
	// wrote with governance-enacted changes derivation cannot reproduce, is
	// kept rather than derived again; GetPParams prefers the newest row.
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
	skipInputRecovery bool,
) error {
	return b.processPreparedBlockTxs(
		ctx, txs, nil, point, epochId, eraId, pp, offsets, acc, txn,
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
	skipInputRecovery bool,
) error {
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
			b.indexedTxs++
			if err := b.resetDormancyBeforeCertificates(
				ctx, level, point, txn,
			); err != nil {
				return err
			}
			if err := b.prepareWithdrawalDebit(ctx, txn, level); err != nil {
				return fmt.Errorf(
					"preparing withdrawal debit at slot %d tx %d body %d: %w",
					point.Slot,
					txIndex,
					levelIndex,
					err,
				)
			}
			if err := b.db.SetTransactionBatchedWithOpts(
				ctx,
				level, point, uint32(storageIndex), //nolint:gosec
				updateEpoch, paramUpdates,
				b.calculateCertDeposits(level, eraId, pp), offsets, acc, txn,
				database.BatchedTxIngestOpts{
					SkipConsumedInputRecovery:  skipInputRecovery,
					SkipWithdrawalWitnessWrite: !b.delegatorInactivityEnabled,
					HistoricalBackfill:         true,
					DebitWithdrawals:           b.debitWithdrawals,
					ProtocolMajor:              protocolMajor,
					Prepared:                   preparedLevel,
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
