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

package ouroboros

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/mempool"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocaltxsubmission "github.com/blinklabs-io/gouroboros/protocol/localtxsubmission"
)

// errLocalTxSubmissionMempoolUnavailable is returned by the LocalTxSubmission
// callback when this Ouroboros was built without a mempool. It is a fault of
// the node, not of the submitted transaction, so it carries no CBOR rejection.
var errLocalTxSubmissionMempoolUnavailable = errors.New(
	"local-tx-submission: mempool unavailable",
)

func (o *Ouroboros) localtxsubmissionServerConnOpts(
	trackActivity ...bool,
) []olocaltxsubmission.LocalTxSubmissionOptionFunc {
	return []olocaltxsubmission.LocalTxSubmissionOptionFunc{
		olocaltxsubmission.WithSubmitTxFunc(
			o.instrumentLocaltxsubmissionSubmitTx(
				o.localtxsubmissionServerSubmitTx,
				activityTrackingEnabled(trackActivity),
			),
		),
	}
}

func (o *Ouroboros) instrumentLocaltxsubmissionSubmitTx(
	fn func(olocaltxsubmission.CallbackContext, olocaltxsubmission.MsgSubmitTxTransaction) error,
	trackActivity bool,
) func(olocaltxsubmission.CallbackContext, olocaltxsubmission.MsgSubmitTxTransaction) error {
	return func(
		ctx olocaltxsubmission.CallbackContext,
		tx olocaltxsubmission.MsgSubmitTxTransaction,
	) error {
		endActivity := o.beginTrustedNtCActivity(
			trackActivity,
			ctx.ConnectionId,
			olocaltxsubmission.ProtocolId,
		)
		defer endActivity()
		start := time.Now()
		err := fn(ctx, tx)
		o.recordProtocolMessage("localtxsubmission", err, time.Since(start))
		return err
	}
}

func (o *Ouroboros) localtxsubmissionServerSubmitTx(
	ctx olocaltxsubmission.CallbackContext,
	tx olocaltxsubmission.MsgSubmitTxTransaction,
) error {
	var group *tracing.AdmissionGroup
	if tracing.Complete() {
		group = tracing.BeginAdmissionGroup(
			"local-tx-submission",
			ctx.ConnectionId.String(),
			tracing.ProtocolSession(ctx.Context()),
			0,
			[]string{""},
		)
	}
	defer group.Finish()
	rawTx, ok := tx.Raw.Content.([]byte)
	if !ok {
		_, submission := group.Submission(context.Background(), "")
		submission.Finish("invalid")
		o.config.Logger.Warn(
			fmt.Sprintf(
				"received local-tx-submission payload with unexpected content type: %T",
				tx.Raw.Content,
			),
			"component", "network",
			"protocol", "local-tx-submission",
			"role", "server",
			"connection_id", ctx.ConnectionId.String(),
		)
		return errors.New(
			"local-tx-submission: unexpected transaction content type",
		)
	}
	if isNilInterface(o.chainMempool) {
		_, submission := group.Submission(context.Background(), "")
		submission.Finish("infrastructure")
		return errLocalTxSubmissionMempoolUnavailable
	}
	// The listener starts protocols before registering the connection, so the
	// manager's teardown signal can be absent here. The protocol's stop signal
	// closes on every bearer teardown regardless of registration; its done
	// signal cannot be used, as it closes only after this callback returns.
	connDone := o.localTxSubmissionConnDone(ctx.ConnectionId)
	var protoStop <-chan struct{}
	if ctx.Server != nil {
		if proto := ctx.Server.ProtocolInstance(); proto != nil {
			protoStop = proto.StopChan()
		}
	}
	valCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if connDone != nil || protoStop != nil {
		go func() {
			select {
			case <-connDone:
				cancel()
			case <-protoStop:
				cancel()
			case <-valCtx.Done():
			}
		}()
	}
	admissionCtx, submission := group.Submission(valCtx, "")
	err := o.admitObservedTx(
		admissionCtx,
		sdkchain.NewPayload(sdkchain.TxView{Type: uint(tx.EraId)}, rawTx),
	)
	finishTxAdmission(submission, err)
	if err != nil {
		o.config.Logger.Error(
			fmt.Sprintf(
				"failed to add transaction to mempool: %s",
				err,
			),
			"component", "network",
			"protocol", "local-tx-submission",
			"role", "server",
			"connection_id", ctx.ConnectionId.String(),
		)
		return localTxSubmissionRejectReason(tx.EraId, err)
	}
	return nil
}

type cborRejectReason interface {
	error
	MarshalCBOR() ([]byte, error)
}

type hardForkApplyTxError struct {
	era           uint16
	err           error
	inputSetEmpty bool
}

type unrepresentableTxSubmissionError struct {
	err error
}

type submittedEraError interface {
	SubmissionEra() uint
}

func localTxSubmissionRejectReason(eraId uint16, err error) error {
	if isLocalTxSubmissionInfrastructureError(err) {
		return errors.New("local transaction submission unavailable")
	}
	var submittedEra submittedEraError
	if errors.As(err, &submittedEra) {
		translatedEra := submittedEra.SubmissionEra()
		if translatedEra <= uint(^uint16(0)) {
			eraId = uint16(translatedEra) // #nosec G115 -- range checked above
		}
	}
	return newLocalTxSubmissionRejectReason(eraId, err)
}

func newLocalTxSubmissionRejectReason(
	eraId uint16,
	err error,
) error {
	if err == nil {
		return errors.New("transaction rejection has no cause")
	}
	if _, ok := errors.AsType[cborRejectReason](err); ok {
		return err
	}
	var inputSetEmpty shelley.InputSetEmptyUtxoError
	var inputSetEmptyPtr *shelley.InputSetEmptyUtxoError
	isInputSetEmpty := errors.As(err, &inputSetEmpty) ||
		errors.As(err, &inputSetEmptyPtr)
	switch eraId {
	case gledger.EraIdConway, gledger.EraIdDijkstra:
		return &hardForkApplyTxError{
			era:           eraId,
			err:           err,
			inputSetEmpty: isInputSetEmpty,
		}
	default:
		if isInputSetEmpty {
			switch eraId {
			case gledger.EraIdShelley, gledger.EraIdAllegra, gledger.EraIdMary,
				gledger.EraIdAlonzo, gledger.EraIdBabbage:
				return &hardForkApplyTxError{
					era:           eraId,
					err:           err,
					inputSetEmpty: true,
				}
			}
		}
	}
	return &unrepresentableTxSubmissionError{err: err}
}

// localTxSubmissionConnDone returns the connection manager's teardown signal
// for the connection, or nil when the connection is not registered yet or no
// manager is wired.
func (o *Ouroboros) localTxSubmissionConnDone(
	connId ouroboros.ConnectionId,
) <-chan struct{} {
	if o.connManager == nil {
		return nil
	}
	conn, done := o.connManager.GetConnectionWithDone(connId)
	if conn == nil {
		return nil
	}
	return done
}

func isLocalTxSubmissionInfrastructureError(err error) bool {
	var fullErr *mempool.MempoolFullError
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, mempool.ErrNilValidator) ||
		errors.Is(err, mempool.ErrMempoolStopped) ||
		errors.Is(err, mempool.ErrPendingStateMoved) ||
		errors.Is(err, mempool.ErrInputResolution) ||
		errors.As(err, &fullErr)
}

func (e *hardForkApplyTxError) Error() string {
	if e.err == nil {
		return "transaction rejection has no cause"
	}
	return e.err.Error()
}

func (e *hardForkApplyTxError) Unwrap() error {
	return e.err
}

func (e *hardForkApplyTxError) MarshalCBOR() ([]byte, error) {
	if e.era == gledger.EraIdConway {
		failures := make([]any, 0, 1)
		causes := mergeMissingVKeyWitnesses(localTxSubmissionCauses(e.err))
		invalidPrev := map[string]struct{}{}
		for _, cause := range causes {
			failure, ok, err := conwayLedgerFailure(cause)
			if err != nil {
				return nil, err
			}
			if !ok {
				failure = []any{conwayLedgerMempoolFailure, cause.Error()}
			}
			if proposal, ok := invalidPrevGovActionIdProposal(failure); ok {
				if _, seen := invalidPrev[string(proposal)]; seen {
					continue
				}
				invalidPrev[string(proposal)] = struct{}{}
			}
			if several, ok := failure.(ledgerFailures); ok {
				failures = append(failures, several...)
				continue
			}
			failures = append(failures, failure)
		}
		return cbor.Encode([]any{[]any{e.era, ledgerList(failures)}})
	}

	var failure []any
	_, allInputsSpent := errors.AsType[*eras.AllInputsSpentError](e.err)
	switch {
	case allInputsSpent && e.era == gledger.EraIdDijkstra:
		failure = []any{dijkstraMempoolAllInputsAreSpent}
	case e.inputSetEmpty && e.era == gledger.EraIdDijkstra:
		failure = []any{
			dijkstraMempoolLedgerFailure,
			[]any{dijkstraLedgerUtxowFailure, e.utxowFailure()},
		}
	case e.inputSetEmpty && e.era == gledger.EraIdConway:
		failure = []any{gledger.ConwayLedgerUtxowFailure, e.utxowFailure()}
	case e.inputSetEmpty:
		failure = []any{gledger.ApplyTxErrorUtxowFailure, e.utxowFailure()}
	case e.era == gledger.EraIdDijkstra:
		failure = []any{dijkstraMempoolFailure, e.err.Error()}
	default:
		return nil, errors.New(
			"transaction rejection cause is not representable as a ledger UTXOW failure",
		)
	}
	return cbor.Encode([]any{[]any{e.era, []any{failure}}})
}

type joinedErrors interface {
	Unwrap() []error
}

type plutusFailureReconstructor interface {
	PlutusFailureReconstruction() ([]byte, error)
}

func localTxSubmissionCauses(err error) []error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(joinedErrors); ok {
		var causes []error
		for _, child := range joined.Unwrap() {
			causes = append(causes, localTxSubmissionCauses(child)...)
		}
		return causes
	}
	// Descend only to reach a join: conwayLedgerFailure matches through
	// wrappers, so matching first would collapse a wrapped join into its
	// first recognized cause. Without a join below, keep the whole chain: a
	// ledger/eras failure detail may wrap a rule failure that is encodable
	// on its own but carries less, such as one account of several. Keep the
	// wrapper itself when nothing below it is recognized, so the
	// mempool-failure text retains its context. A descent that splits
	// nothing ends at a wrapper inside this chain, so keep the whole chain:
	// ledger/eras may stack details for failures the join reports together.
	if cause := errors.Unwrap(err); cause != nil && wrapsJoin(cause) {
		causes := localTxSubmissionCauses(cause)
		if len(causes) > 1 &&
			slices.ContainsFunc(causes, isConwayLedgerFailure) {
			return causes
		}
	}
	return []error{err}
}

// wrapsJoin reports whether err, or an error its single-error Unwrap chain
// reaches, joins several errors.
func wrapsJoin(err error) bool {
	for ; err != nil; err = errors.Unwrap(err) {
		if _, ok := err.(joinedErrors); ok {
			return true
		}
	}
	return false
}

func isConwayLedgerFailure(cause error) bool {
	_, ok, _ := conwayLedgerFailure(cause)
	return ok
}

func conwayLedgerFailure(cause error) (any, bool, error) {
	if fee, ok := errorValue[shelley.FeeTooSmallUtxoError](cause); ok {
		provided, convErr := ledgerCoin(fee.Provided, "provided fee")
		if convErr != nil {
			return nil, true, convErr
		}
		minimum, convErr := ledgerCoin(fee.Min, "minimum fee")
		if convErr != nil {
			return nil, true, convErr
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoFeeTooSmallUTxO,
			minimum,
			provided,
		}), true, nil
	}
	if _, ok := errorValue[alonzo.NoCollateralInputsError](cause); ok {
		return conwayUtxoFailure(
			[]any{gledger.ConwayUtxoNoCollateralInputs},
		), true, nil
	}
	if isInputSetEmpty(cause) {
		return conwayUtxoFailure(
			[]any{gledger.ConwayUtxoInputSetEmptyUTxO},
		), true, nil
	}
	if failure, ok := conwayScriptIntegrityFailure(cause); ok {
		return failure, true, nil
	}
	if _, ok := errorValue[lcommon.UnexpectedPlutusScriptSuccessError](cause); ok {
		return conwayUtxosFailure([]any{
			conwayUtxosValidationTagMismatch,
			false,
			[]any{conwayTagMismatchPassedUnexpectedly},
		}), true, nil
	}
	if scriptFailure, ok := errorValue[lcommon.PlutusScriptFailedError](cause); ok {
		var reconstructor plutusFailureReconstructor
		if !errors.As(cause, &reconstructor) {
			return nil, false, nil
		}
		reconstruction, reconstructionErr := reconstructor.PlutusFailureReconstruction()
		if reconstructionErr != nil {
			return nil, true, fmt.Errorf(
				"local-tx-submission: encode Plutus failure reconstruction: %w",
				reconstructionErr,
			)
		}
		message := scriptFailure.Error()
		if scriptFailure.Err != nil {
			message = scriptFailure.Err.Error()
		}
		return conwayUtxosFailure([]any{
			conwayUtxosValidationTagMismatch,
			true,
			[]any{
				conwayTagMismatchFailedUnexpectedly,
				[]any{[]any{conwayPlutusFailure, message, reconstruction}},
			},
		}), true, nil
	}
	return conwayLedgerRuleFailure(cause)
}

// conwayScriptIntegrityProtocolMajor is the first major protocol version at
// which the ledger reports a script integrity hash mismatch with the
// constructor that carries the expected preimage (Alonzo Rules/Utxow.hs,
// checkScriptIntegrityHash).
const conwayScriptIntegrityProtocolMajor = 11

// conwayScriptIntegrityFailure encodes a script integrity hash mismatch with
// the constructor the protocol version selects. A failure without the
// version or without a hash on either side, or at a version needing a
// preimage that is unavailable, is not matched. A zero major version means
// the version is unknown, not that the legacy constructor applies.
func conwayScriptIntegrityFailure(cause error) (any, bool) {
	detail, ok := errors.AsType[*eras.ScriptIntegrityHashMismatchError](cause)
	if !ok {
		return nil, false
	}
	if detail.ProtocolMajor == 0 ||
		(detail.Supplied == nil && detail.Expected == nil) {
		return nil, false
	}
	// Mismatch (StrictMaybe ScriptIntegrityHash): each side is a zero- or
	// one-element list, supplied before expected.
	supplied := strictMaybe(detail.Supplied)
	expected := strictMaybe(detail.Expected)
	if detail.ProtocolMajor < conwayScriptIntegrityProtocolMajor {
		return []any{
			gledger.ConwayLedgerUtxowFailure,
			[]any{gledger.ConwayUtxowPPViewHashesDontMatch, supplied, expected},
		}, true
	}
	// The preimage is absent exactly when the expected hash is; with an
	// expected hash and no preimage, the preimage is unknown.
	preimage := []any{}
	if detail.Expected != nil {
		if detail.Preimage == nil {
			return nil, false
		}
		preimage = []any{detail.Preimage}
	}
	// This constructor encodes the Mismatch as one nested record rather
	// than inline, then the preimage as StrictMaybe ByteString.
	return []any{
		gledger.ConwayLedgerUtxowFailure,
		[]any{
			gledger.ConwayUtxowScriptIntegrityHashMismatch,
			[]any{supplied, expected},
			preimage,
		},
	}, true
}

func isInputSetEmpty(cause error) bool {
	if _, ok := errorValue[shelley.InputSetEmptyUtxoError](cause); ok {
		return true
	}
	var ptr *shelley.InputSetEmptyUtxoError
	return errors.As(cause, &ptr) && ptr != nil
}

func conwayUtxoFailure(failure any) []any {
	return []any{
		gledger.ConwayLedgerUtxowFailure,
		[]any{gledger.ConwayUtxowUtxoFailure, failure},
	}
}

func conwayUtxosFailure(failure any) []any {
	return conwayUtxoFailure([]any{gledger.ConwayUtxoUtxosFailure, failure})
}

func errorValue[T error](err error) (T, bool) {
	var value T
	if errors.As(err, &value) {
		return value, true
	}
	return value, false
}

func ledgerCoin(value *big.Int, field string) (uint64, error) {
	if value == nil || value.Sign() < 0 || !value.IsUint64() {
		return 0, fmt.Errorf(
			"local-tx-submission: %s is outside the ledger coin domain",
			field,
		)
	}
	return value.Uint64(), nil
}

func (e *unrepresentableTxSubmissionError) Error() string {
	if e.err == nil {
		return "transaction rejection has no cause"
	}
	return e.err.Error()
}

func (e *unrepresentableTxSubmissionError) Unwrap() error {
	return e.err
}

func (e *unrepresentableTxSubmissionError) MarshalCBOR() ([]byte, error) {
	return nil, fmt.Errorf(
		"transaction rejection is not representable in the local-tx-submission protocol: %w",
		e.err,
	)
}

const (
	conwayLedgerMempoolFailure          = 7
	conwayUtxosValidationTagMismatch    = 0
	conwayTagMismatchPassedUnexpectedly = 0
	conwayTagMismatchFailedUnexpectedly = 1
	conwayPlutusFailure                 = 1
	dijkstraMempoolFailure              = 2
	dijkstraMempoolAllInputsAreSpent    = 3
	dijkstraMempoolLedgerFailure        = 1
	dijkstraLedgerUtxowFailure          = 1
)

func (e *hardForkApplyTxError) utxowFailure() []any {
	switch e.era {
	case gledger.EraIdShelley, gledger.EraIdAllegra, gledger.EraIdMary:
		return []any{
			gledger.ShelleyUtxowUtxoFailure,
			[]any{gledger.UtxoFailureInputSetEmpty},
		}
	case gledger.EraIdAlonzo:
		return []any{
			gledger.AlonzoUtxowShelleyInAlonzo,
			[]any{
				gledger.ShelleyUtxowUtxoFailure,
				[]any{gledger.UtxoFailureInputSetEmpty},
			},
		}
	case gledger.EraIdBabbage:
		return []any{
			gledger.BabbageUtxowUtxoFailure,
			[]any{
				gledger.BabbageUtxoAlonzoInBabbage,
				[]any{gledger.UtxoFailureInputSetEmpty},
			},
		}
	case gledger.EraIdConway:
		return []any{
			gledger.ConwayUtxowUtxoFailure,
			[]any{gledger.ConwayUtxoInputSetEmptyUTxO},
		}
	case gledger.EraIdDijkstra:
		return []any{
			gledger.ConwayUtxowUtxoFailure,
			[]any{gledger.ConwayUtxoInputSetEmptyUTxO},
		}
	default:
		return nil
	}
}
