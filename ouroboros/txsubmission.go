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

package ouroboros

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/internal/txsize"
	"github.com/blinklabs-io/dingo/mempool"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/gouroboros/protocol"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
)

const (
	txsubmissionRequestTxIdsCount       = 10              // Number of TxIds to request from peer at one time
	txsubmissionMaxAdmissionRetryStreak = 3               // Pause one offered TX after this many transient admission failures
	txsubmissionMaxBackoff              = 5 * time.Second // Cap on exponential backoff wait
	txsubmissionBaseBackoff             = 150 * time.Millisecond
	txsubmissionLogEvery                = 10 // Log every Nth rate limit hit after the 1st
	// Match the reference TxSubmission V2 advertised-size discrepancy.
	txsubmissionMaxSizeDiscrepancy uint64 = 32
	// Give up on a peer only after this many consecutive rejected replies.
	// A single bad reply drops that reply and keeps the pull loop running.
	txsubmissionMaxConsecutiveReplyMismatches = 3
)

// What gouroboros reports when a reply arrives with no request pending. The
// protocol state machine refuses it first, naming the message type and the
// state; the server's own handler repeats the check as a backstop.
var (
	txsubmissionReplyTxIdsNotAllowedErr = fmt.Sprintf(
		"message %T not allowed in current protocol state",
		(*txsubmission.MsgReplyTxIds)(nil),
	)
	txsubmissionReplyTxsNotAllowedErr = fmt.Sprintf(
		"message %T not allowed in current protocol state",
		(*txsubmission.MsgReplyTxs)(nil),
	)
	txsubmissionReplyTxIdsNoRequestErr = txsubmission.ProtocolName +
		": received ReplyTxIds without a pending request"
	txsubmissionReplyTxsNoRequestErr = txsubmission.ProtocolName +
		": received ReplyTxs without a pending request"
)

var (
	errTxsubmissionMempoolUnavailable = errors.New(
		"tx-submission: mempool unavailable",
	)
	errTxsubmissionAdmissionRetriesExhausted = errors.New(
		"txsubmission admission retries exhausted",
	)
	errTxsubmissionAdmissionStopped = errors.New(
		"txsubmission admission wait stopped",
	)
	errTxsubmissionReplySizeMismatch = errors.New(
		"txsubmission reply size mismatch",
	)
)

// txsubmissionReplyRejection tags a reply validation failure with the reason
// it is counted under while keeping the original message and error chain.
type txsubmissionReplyRejection struct {
	reason string
	err    error
}

func (e *txsubmissionReplyRejection) Error() string { return e.err.Error() }
func (e *txsubmissionReplyRejection) Unwrap() error { return e.err }

func rejectTxsubmissionReply(reason string, err error) error {
	return &txsubmissionReplyRejection{reason: reason, err: err}
}

// txsubmissionReplyRejectionReason classifies a validateTxsubmissionReply
// error for the rejected-reply counter.
func txsubmissionReplyRejectionReason(err error) string {
	if rejection, ok := errors.AsType[*txsubmissionReplyRejection](err); ok {
		return rejection.reason
	}
	if errors.Is(err, errTxsubmissionReplySizeMismatch) {
		return txsubmissionRejectSizeMismatch
	}
	return txsubmissionRejectOther
}

// txsubmissionRequestTxsRejection reports whether a RequestTxs error is
// gouroboros rejecting the peer's reply, and the rejected-reply reason to
// count it under. It covers the refusals that carry no typed
// ReplyRejectedError, which the caller handles first: a count over the
// protocol limit is count_exceeded and any other protocol violation is other.
// A request this node sent within the limit cannot fail the request-side
// checks, so a protocol violation error here is the peer's. Transport and
// shutdown errors are not rejections.
func txsubmissionRequestTxsRejection(
	err error,
	requested int,
) (string, bool) {
	switch {
	case errors.Is(err, protocol.ErrProtocolViolationRequestExceeded):
		if requested > txsubmission.MaxUnackedTxIds {
			return "", false
		}
		return txsubmissionRejectCountExceeded, true
	case errors.Is(err, protocol.ErrProtocolViolationInvalidMessage):
		return txsubmissionRejectOther, true
	}
	return "", false
}

// txsubmissionRejectReason maps the reason gouroboros gave for refusing a
// reply to the reason label of replies_rejected_total.
func txsubmissionRejectReason(
	reason txsubmission.ReplyRejectionReason,
) string {
	switch reason {
	case txsubmission.ReplyRejectionCountExceeded:
		return txsubmissionRejectCountExceeded
	case txsubmission.ReplyRejectionBodySize,
		txsubmission.ReplyRejectionAdvertisedSize:
		return txsubmissionRejectSizeMismatch
	case txsubmission.ReplyRejectionDecode:
		return txsubmissionRejectDecode
	case txsubmission.ReplyRejectionUnrequested:
		return txsubmissionRejectHashMismatch
	case txsubmission.ReplyRejectionDuplicate:
		return txsubmissionRejectDuplicate
	}
	return txsubmissionRejectOther
}

// classifyTxsubmissionUnsolicitedReply reports which reply a connection was
// closed over when err says gouroboros received it in a state that does not
// accept it, and "" for any other close. gouroboros has no typed error for
// this, and its connection wraps every forwarded mini-protocol error, so the
// message is matched at any depth of the wrap chain as
// classifyKeepaliveTimeoutClose does. A reply that arrives after its request
// was abandoned and one that was never requested are the same violation to
// the protocol state machine.
func classifyTxsubmissionUnsolicitedReply(err error) string {
	for ; err != nil; err = errors.Unwrap(err) {
		msg := err.Error()
		switch {
		case strings.Contains(msg, txsubmissionReplyTxIdsNotAllowedErr),
			strings.Contains(msg, txsubmissionReplyTxIdsNoRequestErr):
			return txsubmissionUnsolicitedReplyTxIds
		case strings.Contains(msg, txsubmissionReplyTxsNotAllowedErr),
			strings.Contains(msg, txsubmissionReplyTxsNoRequestErr):
			return txsubmissionUnsolicitedReplyTxs
		}
	}
	return ""
}

// cborHeadLen returns the encoded length in bytes of a CBOR head (the
// initial byte plus any following argument bytes) whose argument is v.
func cborHeadLen(v uint64) uint64 {
	switch {
	case v <= 0x17:
		return 1
	case v <= 0xff:
		return 2
	case v <= 0xffff:
		return 3
	case v <= 0xffffffff:
		return 5
	default:
		return 9
	}
}

// txsubmissionWireSize returns the size of one MsgReplyTxs item as it
// appears on the wire, given the era ID and the length of the unwrapped
// transaction body.
//
// gouroboros decodes each item -- [eraId, #6.24(bytes)] -- and keeps only
// the tag-24 payload, so TxBody.TxBody is the inner transaction CBOR. A
// cardano-node peer advertises the spec-correct wire size in MsgReplyTxIds
// (ouroboros-consensus SupportsMempool.txWireSize, which is deliberately
// distinct from txInBlockSize), covering the whole wrapped item:
//
//	array(2) header + era ID uint  2 bytes for era IDs <= 23
//	tag 24 (0xd8 0x18)             2 bytes
//	byte-string length header      1, 2, 3, 5 or 9 bytes
//
// so the advertised value exceeds len(TxBody) by 6 bytes for a 24..255 byte
// body and by 7 bytes for a 256..65535 byte body.
func txsubmissionWireSize(eraId uint16, bodyLen int) uint64 {
	body := uint64(0)
	if bodyLen > 0 {
		body = uint64(bodyLen)
	}
	// 1 byte for the definite-length array(2) header, the era ID head, the
	// two-byte tag 24 head, then the byte string itself.
	return 1 + cborHeadLen(uint64(eraId)) + 2 + cborHeadLen(body) + body
}

// txsubmissionTxDecoder decodes one MsgReplyTxs body. validateTxsubmissionReply
// receives it rather than naming the ledger decoder directly, so the panic
// containment wrapped around the call can be driven by a decoder that really
// panics; production always supplies Ouroboros.decodeTxsubmissionTx.
type txsubmissionTxDecoder func(txType uint, txCbor []byte) (ledger.Transaction, error)

type validatedTxsubmissionBody struct {
	body txsubmission.TxBody
	hash ledger.Blake2b256
	// rejection is the ledger's verdict on a body that matched its requested
	// ID but was refused before the full decode (MaxTxSize).
	rejection error
	// wireSizeAdvertised records that the peer advertised the wrapped wire
	// size for this body rather than the unwrapped body size.
	wireSizeAdvertised bool
}

// validateTxsubmissionReply verifies the complete reply before its first
// transaction is admitted. The advertised sizes are part of the request
// budget, so each body must match one of the two size metrics the peer can
// legitimately have advertised for it: the unwrapped body size, or the
// wrapped wire size that cardano-node advertises (see txsubmissionWireSize),
// within the reference TxSubmission V2 discrepancy in either direction. The
// aggregate predecode allowance accounts for the same bounded discrepancy
// without removing the byte-budget guard.
//
// A body over MaxTxSize does not fail the reply: once its ID is checked it is
// returned with the ledger's rejection set, so the rest of the reply is still
// admitted.
//
// A body whose bytes panic the decoder is contained here and reported as an
// ordinary decode failure wrapping safedecode.ErrDecodePanic, so it leaves by
// the route a malformed body already takes -- the whole reply dropped, nothing
// admitted -- instead of unwinding into the per-peer protocol goroutine, which
// has no recover above it and would take the process down with it.
func validateTxsubmissionReply(
	requested []txsubmission.TxIdAndSize,
	returned []txsubmission.TxBody,
	decode txsubmissionTxDecoder,
) ([]validatedTxsubmissionBody, error) {
	if len(returned) > len(requested) {
		return nil, rejectTxsubmissionReply(
			txsubmissionRejectCountExceeded,
			fmt.Errorf(
				"txsubmission reply count exceeds request: requested %d, received %d",
				len(requested),
				len(returned),
			),
		)
	}
	var requestedBytes uint64
	requestedIndex := make(map[[32]byte]int, len(requested))
	for index, requestedTx := range requested {
		requestedSize := uint64(requestedTx.Size)
		if requestedSize > math.MaxUint64-requestedBytes {
			return nil, fmt.Errorf("%w: advertised byte budget overflow", errTxsubmissionReplySizeMismatch)
		}
		requestedBytes += requestedSize
		// Preserve the first announcement if an ID appears more than once.
		if _, exists := requestedIndex[requestedTx.TxId.TxId]; !exists {
			requestedIndex[requestedTx.TxId.TxId] = index
		}
	}
	if uint64(len(returned)) > math.MaxUint64/txsubmissionMaxSizeDiscrepancy {
		return nil, fmt.Errorf("%w: discrepancy budget overflow", errTxsubmissionReplySizeMismatch)
	}
	toleranceBytes := uint64(len(returned)) * txsubmissionMaxSizeDiscrepancy
	if toleranceBytes > math.MaxUint64-requestedBytes {
		return nil, fmt.Errorf("%w: reply byte budget overflow", errTxsubmissionReplySizeMismatch)
	}
	remainingBytes := requestedBytes + toleranceBytes
	for index, txBody := range returned {
		bodySize := uint64(len(txBody.TxBody))
		if bodySize > remainingBytes {
			return nil, fmt.Errorf(
				"%w: reply exceeds byte limit at index %d: advertised total %d, remaining %d, body %d, wire %d, era %d",
				errTxsubmissionReplySizeMismatch,
				index,
				requestedBytes,
				remainingBytes,
				bodySize,
				txsubmissionWireSize(txBody.EraId, len(txBody.TxBody)),
				txBody.EraId,
			)
		}
		remainingBytes -= bodySize
	}
	validatedByIndex := make(map[int]validatedTxsubmissionBody, len(returned))
	for i, txBody := range returned {
		tx, err := safedecode.Guard(func() (ledger.Transaction, error) {
			return decode(uint(txBody.EraId), txBody.TxBody)
		})
		var txHash ledger.Blake2b256
		var rejection error
		if err == nil {
			txHash = tx.Hash()
		} else if hash, ok := oversizedTxsubmissionTxHash(
			uint(txBody.EraId),
			txBody.TxBody,
			err,
		); ok {
			txHash, rejection = hash, err
		} else {
			return nil, rejectTxsubmissionReply(
				txsubmissionRejectDecode,
				fmt.Errorf(
					"txsubmission reply transaction %d decode failed: %w",
					i,
					err,
				),
			)
		}
		matched, found := requestedIndex[[32]byte(txHash)]
		if !found {
			return nil, rejectTxsubmissionReply(
				txsubmissionRejectHashMismatch,
				fmt.Errorf(
					"txsubmission reply hash mismatch at index %d: received %x",
					i,
					txHash.Bytes(),
				),
			)
		}
		if _, duplicate := validatedByIndex[matched]; duplicate {
			return nil, rejectTxsubmissionReply(
				txsubmissionRejectDuplicate,
				fmt.Errorf(
					"txsubmission reply duplicate transaction at index %d: received %x",
					i,
					txHash.Bytes(),
				),
			)
		}
		want := requested[matched]
		if txBody.EraId != want.TxId.EraId {
			return nil, rejectTxsubmissionReply(
				txsubmissionRejectEraMismatch,
				fmt.Errorf(
					"txsubmission reply era mismatch at index %d: requested %d, received %d",
					i,
					want.TxId.EraId,
					txBody.EraId,
				),
			)
		}
		bodySize := uint64(len(txBody.TxBody))
		wireSize := txsubmissionWireSize(txBody.EraId, len(txBody.TxBody))
		var wireSizeAdvertised bool
		advertisedSize := uint64(want.Size)
		switch {
		case advertisedSize == wireSize:
			wireSizeAdvertised = true
		case advertisedSize == bodySize:
			// Peer advertised the unwrapped body size, as Dingo's own
			// client did before it was corrected to advertise the wire
			// size. Still accepted so that a mixed fleet interoperates.
		case txsubmissionSizeMatches(advertisedSize, bodySize):
			// Prefer the body-size classification when both fuzzy windows
			// overlap; this keeps the metric meaningful for near-body peers.
		case txsubmissionSizeMatches(advertisedSize, wireSize):
			wireSizeAdvertised = true
		default:
			return nil, fmt.Errorf(
				"%w at index %d: advertised %d, body %d, wire %d, era %d",
				errTxsubmissionReplySizeMismatch,
				i,
				want.Size,
				bodySize,
				wireSize,
				txBody.EraId,
			)
		}
		validatedByIndex[matched] = validatedTxsubmissionBody{
			body:               txBody,
			hash:               txHash,
			rejection:          rejection,
			wireSizeAdvertised: wireSizeAdvertised,
		}
	}
	// Reply order is not an admission-order contract. Preserve the requested
	// order so an earlier transaction can be admitted before its dependents.
	ret := make([]validatedTxsubmissionBody, 0, len(returned))
	for requestedIdx := range requested {
		if validated, ok := validatedByIndex[requestedIdx]; ok {
			ret = append(ret, validated)
		}
	}
	return ret, nil
}

// oversizedTxsubmissionTxHash reports the ID of a body the decoder refused for
// exceeding MaxTxSize. That refusal is the ledger's MaxTxSizeUTxO verdict on
// a transaction the peer was asked for, which cardano-node's mempool gives
// for that transaction alone, so it is not a protocol violation; the ID is
// still read from the body bytes and checked against the request like any
// other. Bytes that are not a transaction envelope stay a decode failure.
func oversizedTxsubmissionTxHash(
	txType uint,
	txCbor []byte,
	err error,
) (ledger.Blake2b256, bool) {
	if _, ok := errorValue[shelley.MaxTxSizeUtxoError](err); !ok {
		return ledger.Blake2b256{}, false
	}
	body, ok := txsize.Body(txType, txCbor)
	if !ok {
		return ledger.Blake2b256{}, false
	}
	return common.Blake2b256Hash(body), true
}

// txsubmissionSizeMatches implements Ouroboros Network's inclusive +/-32
// advertised-size discrepancy without overflowing unsigned subtraction.
func txsubmissionSizeMatches(advertised, actual uint64) bool {
	if actual >= advertised {
		return actual-advertised <= txsubmissionMaxSizeDiscrepancy
	}
	return advertised-actual <= txsubmissionMaxSizeDiscrepancy
}

// recordTxsubmissionReplyOutcome records the size-advertisement outcome of
// one reply. Both outcomes are counted in reply BODIES, never in replies:
// accepted_wire_size counts the bodies whose advertisement was the wrapped
// wire size, and a reply dropped for a size mismatch contributes every body
// it carried to rejected, because the whole reply is dropped.
func (o *Ouroboros) recordTxsubmissionReplyOutcome(
	validated []validatedTxsubmissionBody,
	replyBodies int,
	err error,
) {
	o.recordTxsubmissionReplyRejected(err)
	if errors.Is(err, errTxsubmissionReplySizeMismatch) {
		o.recordTxsubmissionReplySize(
			txsubmissionReplySizeRejected,
			replyBodies,
		)
		return
	}
	var wireSized int
	for _, validatedTx := range validated {
		if validatedTx.wireSizeAdvertised {
			wireSized++
		}
	}
	o.recordTxsubmissionReplySize(
		txsubmissionReplySizeAcceptedWire,
		wireSized,
	)
}

// txsubmissionBackoffDuration returns the exponential backoff duration
// for the given number of consecutive rate limit hits, capped at max.
func txsubmissionBackoffDuration(consecutiveHits int) time.Duration {
	if consecutiveHits <= 0 {
		return txsubmissionBaseBackoff
	}
	d := txsubmissionBaseBackoff
	for i := 1; i < consecutiveHits; i++ {
		d *= 2
		if d >= txsubmissionMaxBackoff {
			return txsubmissionMaxBackoff
		}
	}
	return d
}

// retryTxsubmissionAdmission retries transient admission failures. Capacity
// failures wait for the bytes the rejected admission needed; a moved ledger
// snapshot can retry immediately because AddTransaction obtains a new snapshot.
func retryTxsubmissionAdmission(
	add func() error,
	waitForHeadroom func(need int64) bool,
	recordRetry func(int),
) error {
	for retryStreak := 0; ; {
		err := add()
		if err == nil {
			return nil
		}
		full, capacityFailure := errors.AsType[*mempool.MempoolFullError](err)
		if !capacityFailure && !errors.Is(err, mempool.ErrPendingStateMoved) {
			return err
		}
		retryStreak++
		recordRetry(retryStreak)
		if retryStreak >= txsubmissionMaxAdmissionRetryStreak {
			return fmt.Errorf(
				"%w after %d transient failures: %w",
				errTxsubmissionAdmissionRetriesExhausted,
				retryStreak,
				err,
			)
		}
		if capacityFailure {
			if waitForHeadroom == nil {
				return err
			}
			if !waitForHeadroom(int64(full.TxSize)) {
				return errTxsubmissionAdmissionStopped
			}
		}
	}
}

func (o *Ouroboros) txsubmissionServerConnOpts() []txsubmission.TxSubmissionOptionFunc {
	return []txsubmission.TxSubmissionOptionFunc{
		//nolint:staticcheck // WithOnInit omits the required CallbackContext.
		txsubmission.WithInitFunc(
			o.instrumentTxsubmissionInit(o.txsubmissionServerInit),
		),
	}
}

func (o *Ouroboros) txsubmissionClientConnOpts() []txsubmission.TxSubmissionOptionFunc {
	return []txsubmission.TxSubmissionOptionFunc{
		txsubmission.WithRequestTxIdsFunc(
			o.instrumentTxsubmissionRequestTxIds(
				o.txsubmissionClientRequestTxIds,
			),
		),
		txsubmission.WithRequestTxsFunc(
			o.instrumentTxsubmissionRequestTxs(o.txsubmissionClientRequestTxs),
		),
	}
}

// instrumentTxsubmissionInit wraps the Init callback. txsubmissionServerInit
// returns immediately after launching the per-peer mempool-pump goroutine.
// The metric outcome reflects only that synchronous handoff; errors from
// the long-running goroutine (rate-limit failures, peer disconnects) are
// not visible here.
func (o *Ouroboros) instrumentTxsubmissionInit(
	fn func(txsubmission.CallbackContext) error,
) func(txsubmission.CallbackContext) error {
	return func(ctx txsubmission.CallbackContext) error {
		start := time.Now()
		err := fn(ctx)
		o.recordProtocolMessage("txsubmission", err, time.Since(start))
		return err
	}
}

// instrumentTxsubmissionRequestTxIds wraps the RequestTxIds callback. When
// the peer requests blocking=true and the mempool is empty, the underlying
// callback waits inside consumer.NextTx(true) until a tx arrives, which on
// quiet networks can be seconds to minutes. Those waits land in the
// duration histogram and dominate p95/p99 — operators reading the
// histogram should treat long tails for txsubmission as expected idle
// time, not callback work.
func (o *Ouroboros) instrumentTxsubmissionRequestTxIds(
	fn func(txsubmission.CallbackContext, bool, uint16, uint16) ([]txsubmission.TxIdAndSize, error),
) func(txsubmission.CallbackContext, bool, uint16, uint16) ([]txsubmission.TxIdAndSize, error) {
	return func(
		ctx txsubmission.CallbackContext,
		blocking bool,
		ack uint16,
		req uint16,
	) ([]txsubmission.TxIdAndSize, error) {
		start := time.Now()
		ids, err := fn(ctx, blocking, ack, req)
		o.recordProtocolMessage("txsubmission", err, time.Since(start))
		return ids, err
	}
}

func (o *Ouroboros) instrumentTxsubmissionRequestTxs(
	fn func(txsubmission.CallbackContext, []txsubmission.TxId) ([]txsubmission.TxBody, error),
) func(txsubmission.CallbackContext, []txsubmission.TxId) ([]txsubmission.TxBody, error) {
	return func(
		ctx txsubmission.CallbackContext,
		txIds []txsubmission.TxId,
	) ([]txsubmission.TxBody, error) {
		start := time.Now()
		bodies, err := fn(ctx, txIds)
		o.recordProtocolMessage("txsubmission", err, time.Since(start))
		return bodies, err
	}
}

func (o *Ouroboros) txsubmissionClientStart(
	connId ouroboros.ConnectionId,
) error {
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		return fmt.Errorf("failed to lookup connection ID: %s", connId.String())
	}
	tx := conn.TxSubmission()
	if tx == nil {
		return fmt.Errorf(
			"TxSubmission protocol not available on connection: %s",
			connId.String(),
		)
	}
	// Register only after all required connection state has been verified. This
	// avoids leaving a stale consumer behind when startup cannot proceed.
	if consumer := o.mempool.NewConsumer(connId); consumer == nil {
		return mempool.ErrMempoolStopped
	}
	tx.Client.Init()
	return nil
}

func (o *Ouroboros) txsubmissionServerInit(
	ctx txsubmission.CallbackContext,
) error {
	// Start async loop to request transactions from the peer's mempool
	go func() {
		conn, connDone := o.connManager.GetConnectionWithDone(ctx.ConnectionId)
		if conn == nil {
			return
		}
		defer o.beginTxsubmissionServerSession(ctx.ConnectionId)()
		validationCtx, cancelValidation := context.WithCancel(context.Background())
		defer cancelValidation()
		validationCtx = mempool.WithPeerSubmission(validationCtx)
		var session uint64
		if tracing.Complete() {
			session = tracing.ProtocolSession(ctx.Context())
		}
		var admissionGroup *tracing.AdmissionGroup
		defer func() { admissionGroup.Finish() }()
		// The synchronous handoff metric cannot see how this loop ends, so
		// record the reason here. Anything not set below is the connection
		// closing under it.
		exitReason := txsubmissionLoopExitConnectionClosed
		defer func() { o.recordTxsubmissionLoopExit(exitReason) }()
		// No claim may outlive the loop that holds it.
		defer o.txsubmissionClaims.releaseConn(ctx.ConnectionId)
		// A headroom wait also ends when the connection closes under it,
		// which is not a headroom problem.
		headroomExitReason := func() string {
			select {
			case <-connDone:
				return txsubmissionLoopExitConnectionClosed
			default:
				return txsubmissionLoopExitHeadroomUnavailable
			}
		}
		go func() {
			select {
			case <-connDone:
				cancelValidation()
			case <-validationCtx.Done():
			}
		}()
		var consecutiveRateLimits int
		var rateLimitTotal int
		var consecutiveImpossibleOffers int
		var consecutiveReplyMismatches int
		// Under admission limits only the prefix of an offer that fits
		// headroom is fetched. The server holds every offered ID
		// unacknowledged until a request acknowledges it, so the offer's
		// remainder stays in pending, oldest first, and is fetched before
		// anything new is requested. settled counts the IDs at the head of
		// the server's unacknowledged window that were fetched or rejected,
		// which is all the next request may acknowledge.
		var pending []txsubmission.TxIdAndSize
		var settled int
		// Offered IDs another peer is fetching. They stay unfetched and
		// unacknowledged until that peer settles or loses its claim, so a
		// peer that fails cannot take the transaction with it.
		var deferred []txsubmission.TxIdAndSize
		// IDs this peer waited out and will fetch whatever other peers
		// claim, so a later claim check cannot defer them again.
		decided := make(map[[32]byte]struct{})
		peerScore := txsubmissionPeerScore{threshold: o.txsubmissionPeerScoreThreshold}
		backoffTimer := time.NewTimer(0)
		backoffTimer.Stop()
		defer backoffTimer.Stop()

		for {
			delay := peerScore.claimDelay()
			// A peer outside the fast tier is parked between ID requests, not
			// while the rest of an earlier offer is fetched. The longer of
			// the two waits applies.
			localRoot := o.peerGov != nil &&
				o.peerGov.IsLocalRootConnection(ctx.ConnectionId)
			if len(pending) == 0 {
				if tierDelay := o.txsubmissionTiers.delay(
					ctx.ConnectionId,
					localRoot,
				); tierDelay > delay {
					delay = tierDelay
				}
			}
			if delay > 0 {
				select {
				case <-o.txsubmissionTiers.waitChan(delay, backoffTimer):
				case <-connDone:
					return
				}
			}
			headroom, limitAdmission := o.mempool.(mempool.AdmissionHeadroom)
			var carry []txsubmission.TxIdAndSize
			if len(deferred) > 0 {
				var ok bool
				carry, ok = o.awaitTxsubmissionClaims(
					ctx.ConnectionId,
					deferred,
					connDone,
				)
				if !ok {
					return
				}
				for _, offer := range carry {
					decided[offer.TxId.TxId] = struct{}{}
				}
				if limitAdmission {
					// Deferring took these IDs out of settled. Those that
					// need no fetch are settled again here; the ones to
					// fetch rejoin pending and are counted when selected.
					settled += len(deferred) - len(carry)
					pending = append(carry, pending...)
					carry = nil
				}
				deferred = nil
			}
			requestCount := txsubmissionRequestTxIdsCount
			if limiter := o.txSubmissionRateLimiter; limiter != nil &&
				limiter.burst >= 1 && limiter.burst < float64(requestCount) {
				requestCount = int(limiter.burst)
			}
			fresh := (!limitAdmission || len(pending) == 0) && len(carry) == 0
			if limitAdmission && fresh {
				if !headroom.WaitForAdmissionHeadroom(
					1,
					connDone,
				) {
					exitReason = headroomExitReason()
					return
				}
			}
			var txIds []txsubmission.TxIdAndSize
			if fresh {
				o.txsubmissionTiers.requested(ctx.ConnectionId)
				done := make(chan struct{})
				var err error
				go func() {
					defer close(done)
					if limitAdmission {
						// Nothing is left unacknowledged, so the request
						// blocks.
						txIds, err = ctx.Server.RequestTxIdsWithAck(
							true,
							settled,
							requestCount,
						)
						return
					}
					txIds, err = ctx.Server.RequestTxIds(
						true,
						requestCount,
					)
				}()
				select {
				case <-done:
				case <-connDone:
					// A failed request ends the connection, so both channels
					// can be ready and select picks one at random. The
					// request returns once the protocol shuts down; read its
					// outcome rather than reporting its failure as a close.
					<-done
				}
				if err != nil {
					// Peer requested shutdown
					if errors.Is(err, txsubmission.ErrStopServerProcess) {
						exitReason = txsubmissionLoopExitPeerDone
						return
					}
					// Don't log on connection close
					if errors.Is(err, protocol.ErrProtocolShuttingDown) {
						return
					}
					exitReason = txsubmissionLoopExitRequestTxIds
					o.config.Logger.Error(
						fmt.Sprintf(
							"failed to get TxIds: %s",
							err,
						),
						"component", "network",
						"protocol", "tx-submission",
						"role", "server",
						"connection_id", ctx.ConnectionId.String(),
					)
					return
				}
				o.recordTxsubmissionTxIdReply(txIds)
				o.recordTxsubmissionOffer(txIds)
				if limitAdmission {
					settled = 0
					pending = txIds
				}
			}
			if limitAdmission {
				txIds = pending
			} else if len(carry) > 0 {
				txIds = carry
			}
			if len(txIds) > 0 {
				if fresh && o.txSubmissionRateLimiter != nil {
					// The request acknowledged the previous offer. Keep this
					// offer until its bodies can be fetched, or rate limiting
					// permanently loses transactions and their dependent inputs.
					for !o.txSubmissionRateLimiter.Allow(ctx.ConnectionId, len(txIds)) {
						consecutiveRateLimits++
						rateLimitTotal++
						o.recordTxsubmissionRateLimitWait()
						if consecutiveRateLimits == 1 ||
							rateLimitTotal%txsubmissionLogEvery == 0 {
							o.config.Logger.Warn(
								"tx submission rate limit exceeded",
								"component", "network",
								"protocol", "tx-submission",
								"role", "server",
								"connection_id", ctx.ConnectionId.String(),
								"tx_count", len(txIds),
								"consecutive_hits", consecutiveRateLimits,
								"total_hits", rateLimitTotal,
							)
						}
						backoffTimer.Reset(
							txsubmissionBackoffDuration(consecutiveRateLimits),
						)
						select {
						case <-backoffTimer.C:
						case <-connDone:
							return
						}
					}
					consecutiveRateLimits = 0
				}
				requestedTxs := make(
					[]txsubmission.TxIdAndSize,
					0,
					len(txIds),
				)
				if limitAdmission {
					// The advertised size may be up to the reference
					// discrepancy below the actual body size. Reserve the
					// complete accepted upper bound and reject offers whose
					// upper bound cannot fit in admission headroom.
					maxAdmissionBytes := headroom.MaxAdmissionHeadroomBytes()
					advertisedBytes := int64(pending[0].Size)
					maxDiscrepancyBytes := int64(txsubmissionMaxSizeDiscrepancy)
					if advertisedBytes >
						maxAdmissionBytes-maxDiscrepancyBytes {
						consecutiveImpossibleOffers++
						o.config.Logger.Warn(
							"peer offered transaction larger than mempool admission capacity",
							"component",
							"network",
							"protocol",
							"tx-submission",
							"role",
							"server",
							"connection_id",
							ctx.ConnectionId.String(),
							"tx_size",
							pending[0].Size,
							"max_admission_bytes",
							headroom.MaxAdmissionHeadroomBytes(),
						)
						// Rejecting the ID deliberately settles it, so the
						// next request acknowledges it.
						pending = pending[1:]
						settled++
						backoffTimer.Reset(txsubmissionBackoffDuration(
							consecutiveImpossibleOffers,
						))
						select {
						case <-backoffTimer.C:
						case <-connDone:
							return
						}
						continue
					}
					consecutiveImpossibleOffers = 0
					if !headroom.WaitForAdmissionHeadroom(
						advertisedBytes+maxDiscrepancyBytes,
						connDone,
					) {
						exitReason = headroomExitReason()
						return
					}
					// Fetch the oldest-first prefix that fits the headroom
					// now free; the rest waits in pending, unacknowledged.
					available := headroom.AdmissionHeadroomBytes()
					need := advertisedBytes + maxDiscrepancyBytes
					fetchCount := 1
					for fetchCount < len(pending) {
						next := int64(pending[fetchCount].Size) +
							maxDiscrepancyBytes
						if need+next > available {
							break
						}
						need += next
						fetchCount++
					}
					requestedTxs = append(requestedTxs, pending[:fetchCount]...)
					pending = pending[fetchCount:]
					settled += fetchCount
				} else {
					requestedTxs = append(requestedTxs, txIds...)
				}
				var held []txsubmission.TxIdAndSize
				requestedTxs, held = o.claimTxsubmissionBodies(
					ctx.ConnectionId,
					requestedTxs,
					decided,
				)
				if len(held) > 0 {
					deferred = append(deferred, held...)
					if limitAdmission {
						settled -= len(held)
					}
				}
				if len(requestedTxs) == 0 {
					continue
				}
				requestTxIds := make(
					[]txsubmission.TxId,
					0,
					len(requestedTxs),
				)
				for _, requestedTx := range requestedTxs {
					requestTxIds = append(requestTxIds, requestedTx.TxId)
				}
				// Request TX content for TxIds from above
				replyID, replyObservation := beginTxReply(
					o.tracingContext(),
					session,
					ctx.ConnectionId,
					requestTxIds,
				)
				o.recordTxsubmissionBodies(
					txsubmissionBodyRequested,
					len(requestTxIds),
				)
				txs, err := ctx.Server.RequestTxs(requestTxIds)
				if err != nil {
					exitReason = txsubmissionLoopExitRequestTxs
					if errors.Is(err, protocol.ErrProtocolShuttingDown) {
						exitReason = txsubmissionLoopExitConnectionClosed
					} else if rejected := (*txsubmission.ReplyRejectedError)(nil); errors.As(err, &rejected) {
						o.recordTxsubmissionReplyRejected(
							rejectTxsubmissionReply(
								txsubmissionRejectReason(rejected.Reason),
								err,
							),
						)
						o.recordTxsubmissionBodies(
							txsubmissionBodyReturned,
							rejected.Bodies,
						)
						o.recordTxsubmissionBodies(
							txsubmissionBodyOmitted,
							max(len(requestTxIds)-rejected.Bodies, 0),
						)
					} else if reason, ok := txsubmissionRequestTxsRejection(
						err,
						len(requestTxIds),
					); ok {
						o.recordTxsubmissionReplyRejected(
							rejectTxsubmissionReply(reason, err),
						)
					}
					endTxReply(replyObservation, len(txs), 0, "transport", err)
					o.config.Logger.Error(
						fmt.Sprintf(
							"failed to get Txs: %s",
							err,
						),
						"component", "network",
						"protocol", "tx-submission",
						"role", "server",
						"connection_id", ctx.ConnectionId.String(),
					)
					return
				}
				o.recordTxsubmissionBodies(txsubmissionBodyReturned, len(txs))
				o.recordTxsubmissionBodies(
					txsubmissionBodyOmitted,
					len(requestTxIds)-len(txs),
				)
				validatedTxs, err := validateTxsubmissionReply(
					requestedTxs,
					txs,
					o.decodeTxsubmissionTx,
				)
				replyOutcome := "validated"
				if err != nil {
					replyOutcome = "invalid"
				}
				endTxReply(
					replyObservation,
					len(txs),
					len(validatedTxs),
					replyOutcome,
					err,
				)
				o.recordTxsubmissionReplyOutcome(
					validatedTxs,
					len(txs),
					err,
				)
				if err != nil {
					o.releaseTxsubmissionClaims(ctx.ConnectionId, requestedTxs)
					consecutiveReplyMismatches++
					o.config.Logger.Error(
						"rejected mismatched txsubmission reply",
						"component", "network",
						"protocol", "tx-submission",
						"role", "server",
						"connection_id", ctx.ConnectionId.String(),
						"consecutive_mismatches", consecutiveReplyMismatches,
						"error", err,
					)
					// One bad reply must not end tx ingest for the life of
					// the connection. Drop the whole reply -- a partially
					// valid batch is still not trusted -- and keep pulling,
					// giving up only on a peer that returns nothing else.
					if consecutiveReplyMismatches >= txsubmissionMaxConsecutiveReplyMismatches {
						exitReason = txsubmissionLoopExitReplyMismatches
						o.config.Logger.Error(
							"stopping tx ingest after repeated mismatched txsubmission replies",
							"component",
							"network",
							"protocol",
							"tx-submission",
							"role",
							"server",
							"connection_id",
							ctx.ConnectionId.String(),
							"consecutive_mismatches",
							consecutiveReplyMismatches,
						)
						return
					}
					backoffTimer.Reset(
						txsubmissionBackoffDuration(
							consecutiveReplyMismatches,
						),
					)
					select {
					case <-backoffTimer.C:
					case <-connDone:
						return
					}
					continue
				}
				consecutiveReplyMismatches = 0
				if tracing.Complete() && len(validatedTxs) > 0 {
					hashes := make([]string, len(validatedTxs))
					for i, tx := range validatedTxs {
						hashes[i] = tx.hash.String()
					}
					admissionGroup = tracing.BeginAdmissionGroup(
						"tx-submission",
						ctx.ConnectionId.String(),
						session,
						replyID,
						hashes,
					)
				}
				var acceptedTxs, rejectedTxs, novelTxs int
				for _, validatedTx := range validatedTxs {
					txBody := validatedTx.body
					txHash := validatedTx.hash
					submissionCtx := validationCtx
					var submission *tracing.AdmissionSubmission
					if admissionGroup != nil {
						submissionCtx, submission = admissionGroup.Submission(
							validationCtx,
							txHash.String(),
						)
					}
					// Admitting a transaction the mempool already holds
					// succeeds without adding it, so novelty is read first.
					alreadyHeld := o.mempool != nil &&
						o.mempool.HasTransaction(txHash.String())
					o.config.Logger.Debug(
						"received tx",
						"tx_hash", txHash,
						"protocol", "tx-submission",
						"role", "server",
						"connection_id", ctx.ConnectionId.String(),
					)
					// Admission headroom can be consumed by another peer
					// between the wait above and this commit, and the ledger
					// snapshot can move while the pool reconciles. Bound both
					// retry paths so one offer cannot stall this peer.
					var waitForHeadroom func(int64) bool
					if limitAdmission {
						waitForHeadroom = func(need int64) bool {
							// Bound the wait to the current admission
							// budget. The exhausted-retry path below rejects
							// a transaction that remains larger than it.
							limit := headroom.MaxAdmissionHeadroomBytes()
							return headroom.WaitForAdmissionHeadroom(
								min(need, limit),
								connDone,
							)
						}
					}
					transientFailureBursts := 0
					permanentlyRejected := false
					// A body refused before its decode already has the
					// ledger's verdict and goes no further than this.
					err = validatedTx.rejection
					for validatedTx.rejection == nil {
						err = retryTxsubmissionAdmission(
							func() error {
								return o.admitObservedTx(
									submissionCtx,
									sdkchain.NewPayload(
										sdkchain.TxView{Type: uint(txBody.EraId)},
										txBody.TxBody,
									),
								)
							},
							waitForHeadroom,
							o.recordTxsubmissionAdmissionRetry,
						)
						if !errors.Is(
							err,
							errTxsubmissionAdmissionRetriesExhausted,
						) {
							break
						}
						full, capacityFailure := errors.AsType[*mempool.MempoolFullError](err)
						if capacityFailure {
							maxAdmissionBytes := headroom.MaxAdmissionHeadroomBytes()
							if int64(full.TxSize) > maxAdmissionBytes {
								o.config.Logger.Warn(
									"rejecting peer transaction larger than mempool admission capacity",
									"component", "network",
									"protocol", "tx-submission",
									"role", "server",
									"connection_id", ctx.ConnectionId.String(),
									"tx_hash", txHash,
									"tx_size", full.TxSize,
									"max_admission_bytes", maxAdmissionBytes,
								)
								permanentlyRejected = true
								break
							}
						}
						transientFailureBursts++
						if transientFailureBursts == 1 ||
							transientFailureBursts%txsubmissionLogEvery == 0 {
							o.config.Logger.Warn(
								"retaining peer transaction after repeated transient mempool admission failures",
								"component",
								"network",
								"protocol",
								"tx-submission",
								"role",
								"server",
								"connection_id",
								ctx.ConnectionId.String(),
								"tx_hash",
								txHash,
								"retry_bursts",
								transientFailureBursts,
								"error",
								err,
							)
						}
						backoffTimer.Reset(
							txsubmissionBackoffDuration(transientFailureBursts),
						)
						select {
						case <-backoffTimer.C:
						case <-connDone:
							return
						}
					}
					if validatedTx.rejection != nil {
						// No admission call ran to record the verdict.
						submission.Finish("invalid")
					}
					finishTxAdmission(submission, err)
					if permanentlyRejected {
						o.recordTxsubmissionAdmission(
							txsubmissionAdmissionTooLarge,
						)
						rejectedTxs++
						continue
					}
					if errors.Is(
						err,
						errTxsubmissionAdmissionStopped,
					) {
						exitReason = headroomExitReason()
						return
					}
					if errors.Is(err, mempool.ErrMempoolStopped) {
						exitReason = txsubmissionLoopExitMempoolStopped
						return
					}
					if errors.Is(
						err,
						mempool.ErrTransactionAlreadyApplied,
					) {
						o.recordTxsubmissionAdmission(
							txsubmissionAdmissionAlreadyApplied,
						)
						o.txsubmissionClaims.settle(
							[32]byte(txHash),
							ctx.ConnectionId,
						)
						o.config.Logger.Debug(
							"ignored peer transaction already applied to ledger",
							"component",
							"network",
							"protocol",
							"tx-submission",
							"role",
							"server",
							"connection_id",
							ctx.ConnectionId.String(),
							"tx_hash",
							txHash.String(),
						)
						continue
					}
					if err != nil {
						o.recordTxsubmissionAdmission(
							txsubmissionAdmissionRejected,
						)
						if txsubmissionRejectionCountsAgainstPeer(err) {
							rejectedTxs++
						}
						o.config.Logger.Error(
							fmt.Sprintf(
								"failed to add tx %x to mempool: %s",
								txHash.Bytes(),
								err,
							),
							"component", "network",
							"protocol", "tx-submission",
							"role", "server",
							"connection_id", ctx.ConnectionId.String(),
						)
						continue
					}
					o.recordTxsubmissionAdmission(
						txsubmissionAdmissionAccepted,
					)
					acceptedTxs++
					o.txsubmissionClaims.settle(
						[32]byte(txHash),
						ctx.ConnectionId,
					)
					if !alreadyHeld {
						novelTxs++
					}
				}
				// Only an accepted or already applied transaction stays
				// settled. A rejection may be this copy's fault (the ID
				// does not cover the witnesses), as may a body the peer
				// left out, so those claims are released for other peers.
				o.releaseTxsubmissionClaims(ctx.ConnectionId, requestedTxs)
				peerScore.observeBatch(acceptedTxs, rejectedTxs)
				if novelTxs > 0 {
					o.txsubmissionTiers.promote(ctx.ConnectionId, localRoot)
				}
				admissionGroup.Finish()
				admissionGroup = nil
			}
		}
	}()
	return nil
}

// recordTxsubmissionOffer counts offered IDs by whether the mempool already
// holds the transaction.
func (o *Ouroboros) recordTxsubmissionOffer(txIds []txsubmission.TxIdAndSize) {
	if o.protocolMetrics == nil || o.mempool == nil {
		return
	}
	var known int
	for _, txId := range txIds {
		if o.mempool.HasTransaction(
			hex.EncodeToString(txId.TxId.TxId[:]),
		) {
			known++
		}
	}
	o.recordTxsubmissionTxIdsOffered(txsubmissionOfferKnown, known)
	o.recordTxsubmissionTxIdsOffered(txsubmissionOfferNew, len(txIds)-known)
}

// txsubmissionClientRequestTxIds answers a peer's RequestTxIds from the
// connection's mempool consumer. A blocking request waits for a transaction.
// When that wait is released without one (shutdown stopping the mempool, or
// connection cleanup cancelling the consumer), or the consumer is already
// gone, it returns ErrStopServerProcess so the client answers with MsgDone:
// the protocol forbids an empty reply to a blocking request. The metric for
// this callback records that stop as a success, not an error.
func (o *Ouroboros) txsubmissionClientRequestTxIds(
	ctx txsubmission.CallbackContext,
	blocking bool,
	ack uint16,
	req uint16,
) ([]txsubmission.TxIdAndSize, error) {
	connId := ctx.ConnectionId
	ret := []txsubmission.TxIdAndSize{}
	consumer := o.mempool.FindConsumer(connId)
	if consumer == nil {
		// The consumer is gone once the connection closes or the mempool
		// stops. A blocking request is then answered as a stop is: with
		// MsgDone, since an error here is reported as the connection's
		// protocol error.
		if blocking {
			return nil, txsubmission.ErrStopServerProcess
		}
		return nil, fmt.Errorf(
			"no mempool consumer for connection: %s",
			connId.String(),
		)
	}
	// Forget only the acknowledged prefix of previously offered transaction
	// bodies. TxSubmission acknowledges the offered-id window in FIFO order;
	// clearing the whole cache here would also drop bodies for ids offered
	// after that prefix that the peer has not acknowledged and may still
	// request.
	if ack > 0 {
		consumer.AcknowledgeOffered(int(ack))
	}
	// Get available TXs
	var tmpTxs []*mempool.MempoolTransaction
	for {
		// nolint:staticcheck
		// The linter wants to move this up into the loop condition, but it's more readable this way
		if len(tmpTxs) >= int(req) {
			break
		}
		if blocking && len(tmpTxs) == 0 {
			// Wait until we see a TX, or until the protocol stops: the
			// connection's close waits for this callback, and the consumer
			// is only cancelled after that close completes.
			var stop <-chan struct{}
			if ctx.Client != nil {
				if proto := ctx.Client.ProtocolInstance(); proto != nil {
					stop = proto.StopChan()
				}
			}
			tmpTx := consumer.NextTxUntil(true, stop)
			if tmpTx == nil {
				// The wait ended without a transaction: the protocol, the
				// connection's consumer or the mempool is stopping. A
				// blocking request may not be answered with no IDs, and
				// gOuroboros refuses such a reply as a protocol violation.
				// The reference ends this wait with MsgDone.
				return nil, txsubmission.ErrStopServerProcess
			}
			tmpTxs = append(tmpTxs, tmpTx)
		} else {
			// Return immediately if no TX is available
			tmpTx := consumer.NextTx(false)
			if tmpTx == nil {
				break
			}
			tmpTxs = append(tmpTxs, tmpTx)
		}
	}
	for _, tmpTx := range tmpTxs {
		// Add to return value
		txHashBytes, err := hex.DecodeString(tmpTx.Hash)
		if err != nil {
			return nil, err
		}
		if len(txHashBytes) != 32 {
			return nil, fmt.Errorf(
				"unexpected tx hash length %d for %s",
				len(txHashBytes),
				tmpTx.Hash,
			)
		}
		var txIdArr [32]byte
		copy(txIdArr[:], txHashBytes)
		eraId := uint16(tmpTx.Type) // #nosec G115
		// Advertise the size of the transaction as it appears on the wire,
		// matching cardano-node's txWireSize. Peers use the advertised size
		// for flow control against the bytes they will actually read off
		// the wire, which includes the tx-submission wrapper.
		txSize := txsubmissionWireSize(eraId, len(tmpTx.Cbor))
		if txSize > math.MaxUint32 {
			return nil, errors.New("tx impossibly large")
		}
		ret = append(
			ret,
			txsubmission.TxIdAndSize{
				TxId: txsubmission.TxId{
					EraId: eraId,
					TxId:  txIdArr,
				},
				Size: uint32(txSize),
			},
		)
	}
	return ret, nil
}

func (o *Ouroboros) txsubmissionClientRequestTxs(
	ctx txsubmission.CallbackContext,
	txIds []txsubmission.TxId,
) ([]txsubmission.TxBody, error) {
	connId := ctx.ConnectionId
	ret := []txsubmission.TxBody{}
	consumer := o.mempool.FindConsumer(connId)
	if consumer == nil {
		return nil, fmt.Errorf(
			"no mempool consumer for connection: %s",
			connId.String(),
		)
	}
	for _, txId := range txIds {
		txHash := hex.EncodeToString(txId.TxId[:])
		tx := consumer.GetTxFromCache(txHash)
		if tx != nil {
			ret = append(
				ret,
				txsubmission.TxBody{
					EraId:  uint16(tx.Type), // #nosec G115
					TxBody: tx.Cbor,
				},
			)
		}
		consumer.RemoveTxFromCache(txHash)
	}
	return ret, nil
}
