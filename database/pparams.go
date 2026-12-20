// Copyright 2025 Blink Labs Software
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
	"context"
	"fmt"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// GetPParams resolves the protocol-parameters row at epoch <= the
// supplied epoch whose era_id matches eraId, then decodes it with
// decodeFunc. The era filter is required because at era boundaries
// the rollover path writes both an old-era row (post-pparams-update)
// and a new-era row (transitionToEra) at the same epoch — without
// the filter, the latest insert wins regardless of shape and the
// caller's era-specific decoder rejects the CBOR on element count.
func (d *Database) GetPParams(
	epoch uint64,
	eraId uint,
	decodeFunc func([]byte) (lcommon.ProtocolParameters, error),
	txn *Txn,
) (lcommon.ProtocolParameters, error) {
	pparams, ppErr := d.GetPParamRows(epoch, eraId, txn)
	if ppErr != nil {
		return nil, ppErr
	}
	if len(pparams) == 0 {
		return nil, nil
	}
	return decodeFunc(pparams[0].Cbor)
}

func (d *Database) SetPParams(
	params []byte,
	slot, epoch uint64,
	era uint,
	txn *Txn,
) error {
	if d.pparamsFromSource() {
		return errNoMetadataStore(nodesettings.FamilyPParamsUpdates)
	}
	if err := d.requireStore("SetPParams"); err != nil {
		return err
	}
	if txn == nil {
		err := d.metadata.SetPParams(params, slot, epoch, era, nil)
		if err != nil {
			return err
		}
	} else {
		err := d.metadata.SetPParams(params, slot, epoch, era, txn.Metadata())
		if err != nil {
			return err
		}
	}
	return nil
}

// ApplyPParamUpdates enacts, for the boundary INTO epoch, the update the
// Shelley update system agreed on among the proposals targeting epoch-1 (see
// selectClassicPParamUpdate), mutating *currentPParams and persisting the
// result for epoch.
func (d *Database) ApplyPParamUpdates(
	ctx context.Context,
	slot, epoch uint64,
	era uint,
	quorum int,
	currentPParams *lcommon.ProtocolParameters,
	decodeFunc func([]byte) (any, error),
	updateFunc func(lcommon.ProtocolParameters, any) (lcommon.ProtocolParameters, error),
	txn *Txn,
) error {
	if txn == nil {
		tmpTxn := d.MetadataTxn(ctx, true)
		defer tmpTxn.Release()
		if err := d.ApplyPParamUpdates(
			ctx,
			slot, epoch, era, quorum, currentPParams,
			decodeFunc, updateFunc, tmpTxn,
		); err != nil {
			return err
		}
		if err := tmpTxn.Commit(); err != nil {
			return fmt.Errorf("commit pparams update: %w", err)
		}
		return nil
	}
	if epoch == 0 {
		// No prior (submission) epoch, so nothing to enact.
		return nil
	}
	// Fetch proposals submitted in the prior epoch; they are what gets enacted
	// as epoch's parameters.
	submissionEpoch := epoch - 1
	pparamUpdates, err := d.getPParamUpdates(
		submissionEpoch, txn.Metadata(),
	)
	if err != nil {
		return fmt.Errorf(
			"get pparam updates for epoch %d: %w", submissionEpoch, err,
		)
	}
	submissionStart, pparamUpdates, err := d.classicHeldRows(
		pparamUpdates, epoch, decodeFunc, txn.Metadata(),
	)
	if err != nil {
		return err
	}
	enactment, err := selectClassicPParamUpdate(
		pparamUpdates, epoch, submissionStart, quorum,
		*currentPParams, decodeFunc,
	)
	if err != nil {
		return err
	}
	if enactment == nil {
		d.logger.Debug(
			"no pparam update reached quorum, skipping",
			"enact_epoch", epoch,
			"submission_epoch", submissionEpoch,
			"proposers", classicPParamProposers(pparamUpdates, submissionEpoch),
			"quorum", quorum,
		)
		return nil
	}
	// Update current pparams
	if *currentPParams == nil {
		return fmt.Errorf(
			"current PParams is nil - cannot apply protocol parameter updates for epoch %d",
			epoch,
		)
	}
	newPParams, err := updateFunc(
		*currentPParams,
		enactment.update,
	)
	if err != nil {
		return fmt.Errorf("apply pparam update: %w", err)
	}
	*currentPParams = newPParams
	d.logger.Debug(
		"updated protocol params",
		"enact_epoch", epoch,
		"submission_epoch", submissionEpoch,
		"votes", enactment.votes,
		"quorum", quorum,
		"pparams", fmt.Sprintf("%#v", currentPParams),
	)
	// Write pparams update to DB
	pparamsCbor, err := cbor.Encode(*currentPParams)
	if err != nil {
		return fmt.Errorf("encode updated pparams: %w", err)
	}
	if d.pparamsFromSource() {
		return errNoMetadataStore(nodesettings.FamilyPParamsUpdates)
	}
	// Store params for the target epoch (epoch) where they take effect
	if err := d.requireStore("ApplyPParamUpdates"); err != nil {
		return err
	}
	return d.metadata.SetPParams(
		pparamsCbor,
		slot,
		epoch,
		era,
		txn.Metadata(),
	)
}

// pparamEnactmentPending reports whether ComputeAndApplyPParamUpdates would
// actually enact a protocol parameter update for epoch, using a read-only
// metadata transaction.
//
// It exists so the txn == nil path can answer that question without holding
// the single metadata writer connection. Reads issued through a read-write
// transaction execute on that transaction's own connection, so probing inside
// one occupies the writer for the duration and contends with block
// processing on SQLite.
func (d *Database) pparamEnactmentPending(
	ctx context.Context,
	epoch uint64,
	quorum int,
) (bool, error) {
	if epoch == 0 {
		// No prior (submission) epoch, so nothing to enact.
		return false, nil
	}
	submissionEpoch := epoch - 1
	var (
		pending     bool
		uniqueCount int
	)
	if err := d.MetadataTxn(ctx, false).Do(func(txn *Txn) error {
		pparamUpdates, err := d.getPParamUpdates(
			submissionEpoch, txn.Metadata(),
		)
		if err != nil {
			return fmt.Errorf(
				"get pparam updates for epoch %d: %w",
				submissionEpoch,
				err,
			)
		}
		uniqueCount = classicPParamProposers(pparamUpdates, submissionEpoch)
		pending = uniqueCount > 0 && uniqueCount >= quorum
		return nil
	}); err != nil {
		return false, err
	}
	if !pending {
		d.logger.Debug(
			"pparam update quorum not met or none pending, skipping",
			"enact_epoch", epoch,
			"submission_epoch", submissionEpoch,
			"uniqueProposals", uniqueCount,
			"quorum", quorum,
		)
	}
	return pending, nil
}

// ComputeAndApplyPParamUpdates computes the new protocol parameters by applying
// the pending update to enact for the given epoch, and persists the result for
// that epoch. The epoch parameter is the epoch where the updates take effect
// (currentEpoch + 1 during epoch rollover); per the Shelley update system the
// enacted update is the one at least quorum genesis keys proposed, with
// identical values, for epoch-1 (see selectClassicPParamUpdate). The quorum
// parameter comes from shelley-genesis.json updateQuorum. The epoch-1 record
// must exist when a proposal for it carries a protocol version update or
// coinsPerUTxOWord, or does not decode (see classicHeldRows).
// Although the interface is passed by value, era-specific update functions may
// mutate its underlying concrete protocol-parameter pointer in place. Callers
// that need the original value preserved must pass an independently owned copy;
// the returned value is the authoritative updated parameter set.
//
// hasPlutusV2CostModelFunc reports whether the enacted update itself (not the
// merged result) explicitly specifies a PlutusV2 cost model (map key 1). This
// is the pre-Conway equivalent of governance.EnactmentResult's
// PlutusV2CostModelWritten: on a network that forks into Babbage before
// receiving a real PlutusV2 cost model, that model can arrive through this
// classic Shelley-style update system (as it did on real mainnet, well before
// CIP-1694 governance existed), and the caller needs the same real-write
// provenance signal here that governance.EnactProposal provides for the
// Conway/Dijkstra path -- comparing the merged result's value before and
// after is unsound for the same reason it is there: HardForkBabbage's
// synthetic default is the real, canonical mainnet value, so a real update
// writing that exact value would otherwise look unchanged. May be nil (no
// signal available for this era, e.g. Byron), in which case the returned bool
// is always false.
func (d *Database) ComputeAndApplyPParamUpdates(
	ctx context.Context,
	slot, epoch uint64,
	era uint,
	quorum int,
	currentPParams lcommon.ProtocolParameters,
	decodeFunc func([]byte) (any, error),
	updateFunc func(
		lcommon.ProtocolParameters,
		any,
	) (lcommon.ProtocolParameters, error),
	hasPlutusV2CostModelFunc func(any) bool,
	txn *Txn,
) (lcommon.ProtocolParameters, bool, error) {
	if txn == nil {
		// Deciding whether anything will be enacted is a pure read, and in the
		// overwhelming majority of epochs it enacts nothing. Probe it on the
		// read connection first and take the single metadata writer only when
		// a write will actually follow: internal/node/backfill.go calls this
		// once per epoch for the whole of a rebootstrap backfill, so holding
		// the writer for the probe costs one writer acquisition per epoch of
		// chain history to answer a question that is almost always "no".
		pending, err := d.pparamEnactmentPending(ctx, epoch, quorum)
		if err != nil {
			return nil, false, err
		}
		if !pending {
			return currentPParams, false, nil
		}
		tmpTxn := d.MetadataTxn(ctx, true)
		defer tmpTxn.Release()
		result, plutusV2CostModelWritten, err := d.ComputeAndApplyPParamUpdates(
			ctx,
			slot,
			epoch,
			era,
			quorum,
			currentPParams,
			decodeFunc,
			updateFunc,
			hasPlutusV2CostModelFunc,
			tmpTxn,
		)
		if err != nil {
			return nil, false, err
		}
		if err := tmpTxn.Commit(); err != nil {
			return nil, false, fmt.Errorf("commit pparams update: %w", err)
		}
		return result, plutusV2CostModelWritten, nil
	}
	if epoch == 0 {
		// No prior (submission) epoch, so nothing to enact.
		return currentPParams, false, nil
	}
	submissionEpoch := epoch - 1
	pparamUpdates, err := d.getPParamUpdates(
		submissionEpoch, txn.Metadata(),
	)
	if err != nil {
		return nil, false, fmt.Errorf(
			"get pparam updates for epoch %d: %w",
			submissionEpoch,
			err,
		)
	}
	enactment, err := ComputeClassicPParamEnactmentFromRows(
		pparamUpdates, epoch, quorum, currentPParams,
		decodeFunc, updateFunc, hasPlutusV2CostModelFunc,
		func(id uint64) (*models.Epoch, error) {
			return d.epochRecord(id, txn.Metadata())
		},
	)
	if err != nil {
		return nil, false, err
	}
	if enactment == nil {
		d.logger.Debug(
			"no pparam update reached quorum, skipping",
			"enact_epoch", epoch,
			"submission_epoch", submissionEpoch,
			"proposers", classicPParamProposers(pparamUpdates, submissionEpoch),
			"quorum", quorum,
		)
		return currentPParams, false, nil
	}
	d.logger.Debug(
		"computed updated protocol params",
		"enact_epoch", epoch,
		"submission_epoch", submissionEpoch,
		"votes", enactment.Votes,
		"quorum", quorum,
		"pparams", fmt.Sprintf("%#v", enactment.PParams),
	)
	if d.pparamsFromSource() {
		return nil, false, errNoMetadataStore(nodesettings.FamilyPParamsUpdates)
	}
	// Store params for the target epoch (epoch) where they take effect
	if err := d.requireStore("ComputeAndApplyPParamUpdates"); err != nil {
		return nil, false, err
	}
	err = d.metadata.SetPParams(
		enactment.Cbor,
		slot,
		epoch,
		era,
		txn.Metadata(),
	)
	if err != nil {
		return nil, false, fmt.Errorf("set pparams: %w", err)
	}
	return enactment.PParams, enactment.PlutusV2CostModelWritten, nil
}

// ClassicPParamEnactment is the update the Shelley update system enacts at an
// epoch boundary, applied to the parameters in force.
type ClassicPParamEnactment struct {
	// PParams is the updated parameters.
	PParams lcommon.ProtocolParameters
	// Cbor is PParams encoded, as stored for the enacting epoch.
	Cbor []byte
	// PlutusV2CostModelWritten reports whether the enacted update itself
	// carried a PlutusV2 cost model.
	PlutusV2CostModelWritten bool
	// Votes is the number of genesis keys that proposed the update.
	Votes int
}

// ComputeClassicPParamEnactmentFromRows selects the update enacted at the
// boundary into epoch from the proposals that target epoch-1 or the epoch
// before it, and applies it to currentPParams. It returns nil when nothing is
// enacted. updateFunc may mutate currentPParams in place, so the caller passes
// parameters it owns. The rows' IDs give their order within a slot, so they
// must increase in the order the proposals were stored. getEpoch reads the
// epoch records of the submission epoch and the epoch before it, only when a
// proposal carries a protocol version update or coinsPerUTxOWord, or does not
// decode (see classicHeldRows). It is the one implementation of enactment: the
// metadata store's write and the live UTxO set's both run it.
func ComputeClassicPParamEnactmentFromRows(
	pparamUpdates []models.PParamUpdate,
	epoch uint64,
	quorum int,
	currentPParams lcommon.ProtocolParameters,
	decodeFunc func([]byte) (any, error),
	updateFunc func(
		lcommon.ProtocolParameters,
		any,
	) (lcommon.ProtocolParameters, error),
	hasPlutusV2CostModelFunc func(any) bool,
	getEpoch func(uint64) (*models.Epoch, error),
) (*ClassicPParamEnactment, error) {
	if epoch == 0 {
		return nil, nil
	}
	submissionStart, pparamUpdates, err := classicHeldRowsFrom(
		pparamUpdates, epoch, decodeFunc, getEpoch,
	)
	if err != nil {
		return nil, err
	}
	selected, err := selectClassicPParamUpdate(
		pparamUpdates, epoch, submissionStart, quorum,
		currentPParams, decodeFunc,
	)
	if err != nil {
		return nil, err
	}
	if selected == nil {
		return nil, nil
	}
	if currentPParams == nil {
		return nil, fmt.Errorf(
			"current PParams is nil - cannot apply protocol parameter updates for epoch %d",
			epoch,
		)
	}
	newPParams, err := updateFunc(currentPParams, selected.update)
	if err != nil {
		return nil, fmt.Errorf("apply pparam update: %w", err)
	}
	pparamsCbor, err := cbor.Encode(newPParams)
	if err != nil {
		return nil, fmt.Errorf("encode updated pparams: %w", err)
	}
	return &ClassicPParamEnactment{
		PParams: newPParams,
		Cbor:    pparamsCbor,
		PlutusV2CostModelWritten: hasPlutusV2CostModelFunc != nil &&
			hasPlutusV2CostModelFunc(selected.update),
		Votes: selected.votes,
	}, nil
}

// ForecastPParamUpdates computes the protocol parameters that the epoch
// rollover will enact for the given epoch by applying the pending proposed
// protocol-parameter update already collected in ledger state, WITHOUT
// persisting anything. It selects the update with selectClassicPParamUpdate,
// exactly as ComputeAndApplyPParamUpdates does, but performs no writes, so it
// is safe to call from header verification and concurrently.
//
// It does not mutate currentPParams: era update functions mutate their
// concrete pointer in place (see PParamsUpdateShelley), so before applying
// an update it clones currentPParams via cloneFunc and mutates the clone.
// The clone happens only when an update will actually be enacted, so the
// common no-op forecast pays no clone cost and returns the original
// currentPParams pointer. When no pending update meets quorum for the
// epoch — no proposals, quorum not met, or epoch is 0 — it returns
// currentPParams unchanged, matching the "nothing enacted" forecast.
func (d *Database) ForecastPParamUpdates(
	epoch uint64,
	quorum int,
	currentPParams lcommon.ProtocolParameters,
	decodeFunc func([]byte) (any, error),
	updateFunc func(
		lcommon.ProtocolParameters,
		any,
	) (lcommon.ProtocolParameters, error),
	cloneFunc func(lcommon.ProtocolParameters) (lcommon.ProtocolParameters, error),
	txn *Txn,
) (lcommon.ProtocolParameters, error) {
	if currentPParams == nil ||
		decodeFunc == nil ||
		updateFunc == nil ||
		cloneFunc == nil ||
		epoch == 0 {
		return currentPParams, nil
	}
	// Fetch proposals submitted in the prior epoch; they are what will be
	// enacted as epoch's parameters.
	submissionEpoch := epoch - 1
	pparamUpdates, err := d.getPParamUpdates(submissionEpoch, metadataOf(txn))
	if err != nil {
		return nil, fmt.Errorf(
			"get pparam updates for epoch %d: %w",
			submissionEpoch,
			err,
		)
	}
	var metadataTxn types.Txn
	if txn != nil {
		metadataTxn = txn.Metadata()
	}
	return ForecastPParamUpdatesFromRows(
		pparamUpdates, epoch, quorum, currentPParams,
		decodeFunc, updateFunc, cloneFunc,
		func(id uint64) (*models.Epoch, error) {
			return d.epochRecord(id, metadataTxn)
		},
	)
}

// ForecastPParamUpdatesFromRows is ForecastPParamUpdates over the proposals
// that target epoch-1 or the epoch before it, however read. The rows' IDs
// give their order within a slot, so they must increase in the order the
// proposals were stored. getEpoch reads the epoch records of the submission
// epoch and the epoch before it, only when a proposal carries a protocol
// version update or coinsPerUTxOWord, or does not decode (see
// classicHeldRows).
func ForecastPParamUpdatesFromRows(
	pparamUpdates []models.PParamUpdate,
	epoch uint64,
	quorum int,
	currentPParams lcommon.ProtocolParameters,
	decodeFunc func([]byte) (any, error),
	updateFunc func(
		lcommon.ProtocolParameters,
		any,
	) (lcommon.ProtocolParameters, error),
	cloneFunc func(lcommon.ProtocolParameters) (lcommon.ProtocolParameters, error),
	getEpoch func(uint64) (*models.Epoch, error),
) (lcommon.ProtocolParameters, error) {
	if currentPParams == nil ||
		decodeFunc == nil ||
		updateFunc == nil ||
		cloneFunc == nil ||
		epoch == 0 {
		return currentPParams, nil
	}
	submissionStart, pparamUpdates, err := classicHeldRowsFrom(
		pparamUpdates, epoch, decodeFunc, getEpoch,
	)
	if err != nil {
		return nil, err
	}
	enactment, err := selectClassicPParamUpdate(
		pparamUpdates, epoch, submissionStart, quorum,
		currentPParams, decodeFunc,
	)
	if err != nil {
		return nil, err
	}
	if enactment == nil {
		return currentPParams, nil
	}
	tmpPParamUpdate := enactment.update
	// Clone before applying: updateFunc mutates its concrete pointer in
	// place, and this forecast must not touch the caller's currentPParams.
	owned, err := cloneFunc(currentPParams)
	if err != nil {
		return nil, fmt.Errorf("clone pparams for forecast: %w", err)
	}
	if owned == nil {
		return currentPParams, nil
	}
	newPParams, err := updateFunc(owned, tmpPParamUpdate)
	if err != nil {
		return nil, fmt.Errorf("apply pparam update: %w", err)
	}
	return newPParams, nil
}

// DeletePParamsAfterSlot removes protocol parameter records added after
// the given slot.
func (d *Database) DeletePParamsAfterSlot(
	ctx context.Context,
	slot uint64,
	txn *Txn,
) error {
	if d.pparamsFromSource() {
		return errNoMetadataStore(nodesettings.FamilyPParamsUpdates)
	}
	if err := d.requireStore("DeletePParamsAfterSlot"); err != nil {
		return err
	}
	return d.withMetadataWriteTxn(ctx, txn, func(txn *Txn) error {
		if err := d.metadata.DeletePParamsAfterSlot(
			slot,
			txn.Metadata(),
		); err != nil {
			return fmt.Errorf(
				"failed to delete pparams after slot %d: %w",
				slot,
				err,
			)
		}
		return nil
	})
}

// DeletePParamUpdatesAfterSlot removes protocol parameter update records
// added after the given slot.
func (d *Database) DeletePParamUpdatesAfterSlot(
	ctx context.Context,
	slot uint64,
	txn *Txn,
) error {
	if d.pparamsFromSource() {
		return errNoMetadataStore(nodesettings.FamilyPParamsUpdates)
	}
	if err := d.requireStore("DeletePParamUpdatesAfterSlot"); err != nil {
		return err
	}
	return d.withMetadataWriteTxn(ctx, txn, func(txn *Txn) error {
		if err := d.metadata.DeletePParamUpdatesAfterSlot(
			slot,
			txn.Metadata(),
		); err != nil {
			return fmt.Errorf(
				"failed to delete pparam updates after slot %d: %w",
				slot,
				err,
			)
		}
		return nil
	})
}

func (d *Database) SetPParamUpdate(
	genesis, params []byte,
	slot, epoch uint64,
	txn *Txn,
) error {
	if d.pparamsFromSource() {
		return errNoMetadataStore(nodesettings.FamilyPParamsUpdates)
	}
	if err := d.requireStore("SetPParamUpdate"); err != nil {
		return err
	}
	if txn == nil {
		err := d.metadata.SetPParamUpdate(genesis, params, slot, epoch, nil)
		if err != nil {
			return err
		}
	} else {
		err := d.metadata.SetPParamUpdate(genesis, params, slot, epoch, txn.Metadata())
		if err != nil {
			return err
		}
	}
	return nil
}
