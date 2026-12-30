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

package ledger

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/governance"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// Buffer pools for memory reuse
// Pre-allocation capacities (currently 10) may need tuning for high-throughput scenarios
var (
	ledgerDeltaPool = sync.Pool{
		New: func() any {
			return &LedgerDelta{}
		},
	}
	transactionRecordSlicePool = sync.Pool{
		New: func() any {
			// Pre-allocate with reasonable capacity and return pointer to slice
			s := make([]TransactionRecord, 0, 10)
			return &s
		},
	}
	certDepositsMapPool = sync.Pool{
		New: func() any {
			return make(map[int]uint64)
		},
	}
	ledgerDeltaBatchPool = sync.Pool{
		New: func() any {
			return &LedgerDeltaBatch{
				deltas: make([]*LedgerDelta, 0, 10),
			}
		},
	}
)

type TransactionRecord struct {
	Tx    lcommon.Transaction
	Index int
}

type LedgerDelta struct {
	Point        ocommon.Point
	BlockEraId   uint
	BlockNumber  uint64
	Transactions []TransactionRecord
	Offsets      *database.BlockIngestionResult // pre-computed CBOR offsets for this block
	donation     uint64
	txSlicePtr   *[]TransactionRecord // store original pointer from pool
	// expandedIndexOffset reserves block indexes consumed by child bodies in
	// earlier validation deltas for the same block.
	expandedIndexOffset uint64
	// skipConsumedInputRecovery leaves a consumed input absent from the
	// ledger state as a no-op instead of recovering its producer from the
	// blob store (see Database.SetTransactionWithOpts). Set only for Leios
	// endorser-block closure application, as the reference ledger's
	// applyLeiosClosure folds the closure without storage recovery.
	skipConsumedInputRecovery bool
	// offsetsPersisted marks a delta whose transactions' blob offsets the
	// caller has already written (see BatchedTxIngestOpts.OffsetsPersisted).
	// Set only for Leios endorser-block closure application.
	offsetsPersisted bool
	// strictConsumedInputs refuses to recover an absent consumed-input producer
	// from the blob store and treats it as a hard error instead.
	// Set only when the block is applied in the steady-state, at-tip, validated
	// context, where every consumed input's producer must already be applied and
	// live. See BatchedTxIngestOpts.StrictAppliedInputConservation.
	strictConsumedInputs bool
	// validated marks the delta a validated block hands back after applying
	// each of its transactions; it carries only the block's donation.
	// LedgerDeltaBatch.apply keeps such a batch on the per-transaction path.
	validated          bool
	closureContextSlot *uint64
	// consensus holds the private snapshot for a delta staged by rollback-only
	// validation. Its epoch cache and parameters can advance across a boundary.
	consensus        *consensusSnapshot
	stageApplyEvents func([]TransactionEvent)
}

// consensusFor returns the delta's registered validation snapshot or the
// published consensus snapshot.
func (d *LedgerDelta) consensusFor(ls *LedgerState) *consensusSnapshot {
	if d.consensus != nil {
		return d.consensus
	}
	return ls.loadConsensusSnapshot()
}

func NewLedgerDelta(
	point ocommon.Point,
	blockEraId uint,
	blockNumber uint64,
) *LedgerDelta {
	delta := ledgerDeltaPool.Get().(*LedgerDelta)
	delta.Point = point
	delta.BlockEraId = blockEraId
	delta.BlockNumber = blockNumber
	delta.Offsets = nil // Reset offsets from previous use
	delta.donation = 0
	delta.expandedIndexOffset = 0
	delta.skipConsumedInputRecovery = false
	delta.offsetsPersisted = false
	delta.strictConsumedInputs = false
	delta.validated = false
	delta.closureContextSlot = nil
	delta.consensus = nil
	delta.stageApplyEvents = nil
	slicePtr := transactionRecordSlicePool.Get().(*[]TransactionRecord)
	delta.Transactions = (*slicePtr)[:0] // Reset slice
	delta.txSlicePtr = slicePtr          // Store original pointer
	return delta
}

func (d *LedgerDelta) Release() {
	// Return the transaction slice to the pool
	if d.txSlicePtr != nil {
		// Reset slice and put original pointer back to pool
		*d.txSlicePtr = (*d.txSlicePtr)[:0]
		transactionRecordSlicePool.Put(d.txSlicePtr)
		d.txSlicePtr = nil
		d.Transactions = nil
	}
	// Clear offsets to avoid retaining large memory across blocks
	d.Offsets = nil
	d.donation = 0
	d.expandedIndexOffset = 0
	d.skipConsumedInputRecovery = false
	d.offsetsPersisted = false
	d.strictConsumedInputs = false
	d.validated = false
	d.closureContextSlot = nil
	d.consensus = nil
	d.stageApplyEvents = nil
	// Return the delta to the pool
	ledgerDeltaPool.Put(d)
}

func (d *LedgerDelta) addTransaction(
	tx lcommon.Transaction,
	index int,
) {
	// Collect transaction
	d.Transactions = append(
		d.Transactions,
		TransactionRecord{Tx: tx, Index: index},
	)
}

func (d *LedgerDelta) apply(
	ctx context.Context,
	ls *LedgerState,
	txn ledgerdb.Txn,
) error {
	return d.applyWithDonationRecording(ctx, ls, txn, true)
}

func (d *LedgerDelta) applyWithoutRecordingDonations(
	ctx context.Context,
	ls *LedgerState,
	txn ledgerdb.Txn,
) error {
	return d.applyWithDonationRecording(ctx, ls, txn, false)
}

func (d *LedgerDelta) applyWithDonationRecording(
	ctx context.Context,
	ls *LedgerState,
	txn ledgerdb.Txn,
	recordDonations bool,
) error {
	// Keep one immutable protocol-parameter snapshot for every certificate in
	// this delta. A parameter publication between certificates must not mix
	// deposit values in one database operation. Load it lazily because
	// certificate-free validation deltas may run before snapshots are
	// initialized during startup.
	var pparams lcommon.ProtocolParameters
	var certEraId uint
	var protocolMajor uint64
	var snapshotLoaded bool
	appliedTxs := make([]bool, len(d.Transactions))
	storageIndexOffset := d.expandedIndexOffset
	for i, tr := range d.Transactions {
		var proposalsValidated bool
		levels, storageBaseIndex, nextStorageIndexOffset, err := expandedTransactionLevelsForApply(
			tr.Tx,
			tr.Index,
			storageIndexOffset,
		)
		if err != nil {
			return err
		}
		storageIndexOffset = nextStorageIndexOffset
		for levelIndex, level := range levels {
			storageIndex := storageBaseIndex + uint64(levelIndex)
			updateEpoch, paramUpdates := level.ProtocolParameterUpdates()
			certs := level.Certificates()
			certDeposits := certDepositsMapPool.Get().(map[int]uint64)
			for certIndex := range certDeposits {
				delete(certDeposits, certIndex)
			}
			if level.IsValid() {
				if err := governance.ResetDormantDRepExpiryBeforeCertificates(
					ctx,
					level,
					d.Point,
					ls.ledgerDB(),
					txn,
				); err != nil {
					certDepositsMapPool.Put(certDeposits)
					return fmt.Errorf(
						"reset DRep dormancy before certificates: %w",
						err,
					)
				}
			}
			if len(certs) > 0 && !snapshotLoaded {
				snapshot := d.consensusFor(ls)
				if snapshot == nil {
					certDepositsMapPool.Put(certDeposits)
					return errors.New(
						"calculate certificate deposit: consensus snapshot unavailable",
					)
				}
				pparams = snapshot.currentPParams
				// The certificates are applied under the ledger's
				// parameters, so their deposits come from the era those
				// parameters belong to. A block of the era before the
				// ledger's, which the boundary block can be, is not
				// charged by its own era's function on the new era's
				// parameters.
				certEraId = snapshot.currentEra.Id
				version, err := GetProtocolVersion(pparams)
				if err != nil {
					certDepositsMapPool.Put(certDeposits)
					return fmt.Errorf(
						"resolve certificate protocol version: %w",
						err,
					)
				}
				protocolMajor = uint64(version.Major)
				snapshotLoaded = true
			}
			for certIndex, cert := range certs {
				deposit, err := ls.calculateCertificateDeposit(
					cert,
					certEraId,
					pparams,
				)
				if err == nil {
					err = requireCertificateDeposit(cert, certEraId, deposit)
				}
				if err != nil {
					certDepositsMapPool.Put(certDeposits)
					return fmt.Errorf("calculate certificate deposit: %w", err)
				}
				if deposit != nil {
					certDeposits[certIndex] = *deposit
				}
			}

			// A withdrawal writes the balance it reads, so a credential with a
			// pending reward round has that round's credit written first.
			if err := ls.foldRewardCreditsForWithdrawals(ctx, level, d.Point.Slot, txn); err != nil {
				certDepositsMapPool.Put(certDeposits)
				return err
			}
			opts := database.BatchedTxIngestOpts{
				SkipConsumedInputRecovery:      d.skipConsumedInputRecovery,
				OffsetsPersisted:               d.offsetsPersisted,
				TrustedImmutableReplay:         ls.trustedReplayActive(),
				LedgerContextSlot:              d.closureContextSlot,
				StrictAppliedInputConservation: d.strictConsumedInputs,
				SkipWithdrawalWitnessWrite:     !ls.config.DelegatorInactivityEnabled,
				ProtocolMajor:                  protocolMajor,
			}
			setErr := ls.ledgerDB().SetTransactionWithOpts(
				ctx,
				level,
				d.Point,
				uint32(storageIndex), //nolint:gosec
				updateEpoch,
				paramUpdates,
				certDeposits,
				d.Offsets,
				txn,
				opts,
			)
			certDepositsMapPool.Put(certDeposits)
			if setErr != nil {
				if errors.Is(setErr, models.ErrRewardWithdrawalExceedsBalance) {
					return &txValidationError{
						BlockPoint: d.Point,
						TxHash: append(
							[]byte(nil),
							level.Hash().Bytes()...),
						Inputs: collectReferencedInputs(level),
						Cause:  setErr,
					}
				}
				return fmt.Errorf(
					"record transaction body %d: %w",
					levelIndex,
					setErr,
				)
			}
			if err := ApplyDijkstraDirectDeposits(
				ctx,
				ls.ledgerDB(),
				level,
				d.Point.Slot,
				txn,
			); err != nil {
				return fmt.Errorf(
					"apply transaction body %d direct deposits: %w",
					levelIndex,
					err,
				)
			}
			// Staged per level, right after its write, so a later level or
			// transaction in this commit resolves this one's outputs from
			// the live UTxO set's overlay.
			utxoEvt, err := utxoEventFor(
				d.Point,
				uint32(tr.Index), //nolint:gosec
				level,
			)
			if err != nil {
				return fmt.Errorf(
					"build transaction body %d UTxO event: %w",
					levelIndex,
					err,
				)
			}
			utxoEvt.EffectiveSlot = d.closureEffectiveSlot()
			ls.stageUtxoSet( //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
				txn,
				nil,
				utxoEvt,
			)
			if level.IsValid() {
				if err := d.processGovernance(
					ctx,
					ls,
					level,
					uint32(storageIndex), //nolint:gosec
					txn,
					&proposalsValidated,
				); err != nil {
					return fmt.Errorf(
						"process transaction body %d governance: %w",
						levelIndex,
						err,
					)
				}
			}
		}
		appliedTxs[i] = true
	}

	// CIP-0163: renew reward-account expirations for the credentials witnessed
	// by this block's transactions. This runs after every transaction's effects
	// (including stake-key registrations that create account rows) have been
	// written to the same DB transaction above, so a credential registered by
	// this block already has an account for the renewal to update, and
	// the renewal commits or rolls back atomically with the block. It is a
	// no-op when the delegator-inactivity gate is off. The renewal is idempotent
	// and monotonic, so applying it per delta (once per block outside
	// validation, once per transaction while validating, where each tx is its
	// own delta) yields the same final expiration as applying it once per block.
	if ls.config.DelegatorInactivityEnabled {
		currentEpoch := ls.stagingEpoch(txn)
		witnessTxs := make([]lcommon.Transaction, 0, len(d.Transactions))
		for i, tr := range d.Transactions {
			if !appliedTxs[i] {
				continue
			}
			witnessTxs = append(witnessTxs, TransactionLevelsForApply(tr.Tx)...)
		}
		ls.renewWitnessedAccountExpirations( //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
			txn,
			currentEpoch,
			d.Point.Slot,
			witnessTxs,
		)
	}

	if recordDonations {
		if err := d.recordNetworkDonations(ls, txn, appliedTxs); err != nil {
			return err
		}
	} else {
		if err := d.accumulateNetworkDonations(appliedTxs); err != nil {
			return err
		}
	}

	// Stage transaction events only after all delta processing succeeds, then
	// publish them once the database transaction commits durably. A later delta
	// failure, rollback, or commit failure discards the callback, so subscribers
	// never derive state from an Apply that did not persist. AfterCommit runs
	// callbacks in registration order, and this callback walks transactions in
	// index order before handing each event to the ledger.tx ordered lane. See
	// publishTransactionEvent.
	applyEvents := make([]TransactionEvent, 0, len(d.Transactions))
	for i, tr := range d.Transactions {
		if !appliedTxs[i] {
			continue
		}
		applyEvents = append(applyEvents, TransactionEvent{
			Transaction: tr.Tx,
			Point:       d.Point,
			BlockNumber: d.BlockNumber,
			TxIndex:     uint32(tr.Index), //nolint:gosec
			Rollback:    false,
		})
	}
	if len(applyEvents) > 0 && d.stageApplyEvents != nil {
		d.stageApplyEvents(applyEvents)
	} else if len(applyEvents) > 0 {
		if ls.config.EventBus == nil {
			return nil
		}
		txn.AfterCommit(func() {
			for _, evt := range applyEvents {
				ls.publishTransactionEvent(ctx, evt)
			}
		})
	}

	return nil
}

// addUint64 returns a+b, or an error instead of wrapping when the sum
// would overflow uint64. Treasury donation and block-donation accumulators
// must fail closed on a corrupt or adversarial value rather than silently
// wrap the recorded amount.
func addUint64(a, b uint64) (uint64, error) {
	if b > ^uint64(0)-a {
		return 0, fmt.Errorf("donation sum overflows uint64: %d + %d", a, b)
	}
	return a + b, nil
}

func (d *LedgerDelta) donate(amount uint64) error {
	sum, err := addUint64(d.donation, amount)
	if err != nil {
		return fmt.Errorf("accumulate donation: %w", err)
	}
	d.donation = sum
	return nil
}

func (d *LedgerDelta) accumulateNetworkDonations(appliedTxs []bool) error {
	// Accumulate Conway treasury donations from this block. Donations move
	// into the treasury at the next epoch boundary (see processEpochRollover);
	// they are recorded here keyed by block slot so a rollback drops them.
	var donation uint64
	for i, tr := range d.Transactions {
		if appliedTxs != nil && !appliedTxs[i] {
			continue
		}
		txDonation, err := TransactionDonation(tr.Tx)
		if err != nil {
			return err
		}
		donation, err = addUint64(donation, txDonation)
		if err != nil {
			return fmt.Errorf("accumulate treasury donation: %w", err)
		}
	}
	return d.donate(donation)
}

// TransactionDonation is the Conway treasury donation a transaction makes
// when applied, summed over its applied bodies. A phase-2 invalid
// transaction donates nothing: it consumes its collateral and its body,
// including any donation, is not applied.
func TransactionDonation(tx lcommon.Transaction) (uint64, error) {
	if !tx.IsValid() {
		return 0, nil
	}
	var donation uint64
	for _, level := range TransactionLevelsForApply(tx) {
		don := level.Donation()
		if don == nil || don.Sign() <= 0 {
			continue
		}
		if !don.IsUint64() {
			return 0, fmt.Errorf(
				"treasury donation exceeds uint64 range: %s",
				don.String(),
			)
		}
		var err error
		donation, err = addUint64(donation, don.Uint64())
		if err != nil {
			return 0, fmt.Errorf("accumulate treasury donation: %w", err)
		}
	}
	return donation, nil
}

func (d *LedgerDelta) recordNetworkDonations(
	ls *LedgerState,
	txn ledgerdb.Txn,
	appliedTxs []bool,
) error {
	// Accumulate Conway treasury donations from this block. Donations move
	// into the treasury at the next epoch boundary (see processEpochRollover);
	// they are recorded here keyed by block slot so a rollback drops them.
	// Only valid transactions contribute: an invalid (phase-2 failed)
	// transaction consumes collateral and its body, including any donation,
	// is not applied.
	if err := d.accumulateNetworkDonations(appliedTxs); err != nil {
		return err
	}
	donation := d.donation
	if donation == 0 {
		return nil
	}

	epoch := ls.stagingEpoch(txn)
	if err := ls.ledgerDB().AddNetworkDonation(
		d.Point.Slot,
		epoch,
		donation,
		txn,
	); err != nil {
		return fmt.Errorf("record network donation: %w", err)
	}

	return nil
}

// processGovernance handles governance proposals, votes, and DRep activity
// certificates from a transaction.
// This is called during delta application for valid Conway-era transactions.
// These items are only present in Conway-era transactions, so this is a no-op
// for pre-Conway eras.
func (d *LedgerDelta) processGovernance(
	ctx context.Context,
	ls *LedgerState,
	tx lcommon.Transaction,
	txIndex uint32,
	txn ledgerdb.Txn,
	validated *bool,
) error {
	proposals := tx.ProposalProcedures()
	votes := tx.VotingProcedures()
	hasDRepActivityCerts := governance.HasDRepActivityCertificates(tx)
	hasDRepDeregistrationCerts := governance.HasDRepDeregistrationCertificates(
		tx,
	)
	requiresConwayParameters := governance.TransactionRequiresConwayParameters(
		tx,
	)

	if !requiresConwayParameters && !hasDRepDeregistrationCerts {
		return nil
	}

	// Determine the block epoch and Conway protocol parameters.
	// These are needed for both proposals (govActionLifetime) and
	// votes (dRepInactivityPeriod for activity tracking).
	contextSlot := d.Point.Slot
	if d.closureContextSlot != nil {
		contextSlot = *d.closureContextSlot
	}
	snapshot := d.consensusFor(ls)
	if snapshot == nil {
		return errors.New("governance consensus snapshot not yet published")
	}
	blockEpoch, err := epochForSlotInCache(
		snapshot.epochCache,
		contextSlot,
	)
	if err != nil {
		return fmt.Errorf(
			"resolve governance block epoch at slot %d: %w",
			contextSlot,
			err,
		)
	}
	pparams := protocolParametersForBlockEra(
		d.BlockEraId,
		snapshot.currentEra,
		ls.eraList(),
		snapshot.currentPParams,
		snapshot.prevEraPParams,
	)

	if requiresConwayParameters {
		conwayPParams := conwayProtocolParameters(pparams)
		if conwayPParams == nil {
			return fmt.Errorf(
				"governance requires Conway protocol parameters, got %T",
				pparams,
			)
		}

		// Process governance proposals
		if len(proposals) > 0 {
			if err := governance.ProcessProposals(
				ctx,
				tx,
				d.Point,
				txIndex,
				blockEpoch.EpochId,
				conwayPParams.GovActionValidityPeriod,
				pparams,
				ls.ledgerDB(),
				txn,
				validated,
			); err != nil {
				return fmt.Errorf("process governance proposals: %w", err)
			}
		}

		// Process governance votes
		if len(votes) > 0 {
			if err := governance.ProcessVotes(
				ctx,
				tx,
				d.Point,
				blockEpoch.EpochId,
				conwayPParams.DRepInactivityPeriod,
				ls.ledgerDB(),
				txn,
			); err != nil {
				return fmt.Errorf("process governance votes: %w", err)
			}
		}

		if hasDRepActivityCerts {
			if err := governance.ProcessDRepActivityCertificates(
				ctx,
				tx,
				d.Point,
				blockEpoch.EpochId,
				conwayPParams.DRepInactivityPeriod,
				uint64(conwayPParams.ProtocolVersion.Major),
				ls.ledgerDB(),
				txn,
			); err != nil {
				return fmt.Errorf("process DRep activity certificates: %w", err)
			}
		}
	}
	if hasDRepDeregistrationCerts {
		if err := governance.ProcessDRepDeregistrationEffects(
			ctx,
			tx,
			d.Point,
			blockEpoch.EpochId,
			ls.ledgerDB(),
			txn,
		); err != nil {
			return fmt.Errorf("process DRep deregistration effects: %w", err)
		}
	}

	return nil
}

func conwayProtocolParameters(
	pparams lcommon.ProtocolParameters,
) *conway.ConwayProtocolParameters {
	switch p := pparams.(type) {
	case *conway.ConwayProtocolParameters:
		return p
	case *dijkstra.DijkstraProtocolParameters:
		if p == nil {
			return nil
		}
		return &p.ConwayProtocolParameters
	default:
		return nil
	}
}

type LedgerDeltaBatch struct {
	deltas []*LedgerDelta
}

func NewLedgerDeltaBatch() *LedgerDeltaBatch {
	batch := ledgerDeltaBatchPool.Get().(*LedgerDeltaBatch)
	batch.deltas = batch.deltas[:0] // Reset slice
	return batch
}

func (b *LedgerDeltaBatch) Release() {
	// Release all individual deltas back to their pools
	for i, delta := range b.deltas {
		if delta != nil {
			delta.Release()
			b.deltas[i] = nil // Avoid double-release
		}
	}
	// Clear the batch slice
	b.deltas = b.deltas[:0]
	// Return the batch to the pool
	ledgerDeltaBatchPool.Put(b)
}

func (b *LedgerDeltaBatch) addDelta(delta *LedgerDelta) {
	b.deltas = append(b.deltas, delta)
}

func (b *LedgerDeltaBatch) apply(
	ctx context.Context,
	ls *LedgerState,
	txn ledgerdb.Txn,
) error {
	for _, delta := range b.deltas {
		if delta == nil {
			continue
		}
		if err := delta.apply(ctx, ls, txn); err != nil {
			return err
		}
	}
	return nil
}

// closureEffectiveSlot is the slot the UTxO changes and certificates of the
// delta's transactions take effect at when they belong to a Leios closure
// applied after its context slot, or zero when they take effect at the
// slot they are applied at.
func (d *LedgerDelta) closureEffectiveSlot() uint64 {
	if d.closureContextSlot == nil || *d.closureContextSlot == d.Point.Slot {
		return 0
	}
	return *d.closureContextSlot
}
