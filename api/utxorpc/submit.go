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

package utxorpc

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/mempool"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	submit "github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit/submitconnect"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// submitServiceServer implements the SubmitService API
type submitServiceServer struct {
	submitconnect.UnimplementedSubmitServiceHandler
	utxorpc *Utxorpc
	// version is the schema version the service answers in.
	version wireVersion
}

func waitForTxConfirmedTransaction(
	eventData any,
) (gledger.Transaction, bool) {
	txEvent, ok := eventData.(ledger.TransactionEvent)
	if !ok || txEvent.Rollback || txEvent.Transaction == nil {
		return nil, false
	}
	return txEvent.Transaction, true
}

type waitForTxConfirmation struct {
	ref  []byte
	hash string
}

// SubmitTx
func (s *submitServiceServer) SubmitTx(
	ctx context.Context,
	req *connect.Request[submit.SubmitTxRequest],
) (*connect.Response[submit.SubmitTxResponse], error) {
	txRaw := req.Msg.GetTx()

	s.utxorpc.config.Logger.Info("Got a SubmitTx request")
	resp := &submit.SubmitTxResponse{}

	txRawBytes := txRaw.GetRaw()
	if err := mempool.CheckSubmittedTxSize(
		s.utxorpc.config.Mempool, txRawBytes,
	); err != nil {
		return nil, fmt.Errorf("failed to add tx to mempool: %w", err)
	}
	txType, err := safedecode.TransactionType(txRawBytes)
	if err != nil {
		return nil, fmt.Errorf("failed decoding tx: %w", err)
	}
	tx, err := safedecode.Transaction(txType, txRawBytes)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to decode transaction from CBOR: %w",
			err,
		)
	}
	if tx == nil {
		return nil, errors.New("decoded transaction is nil")
	}
	txHash := tx.Hash()
	// Add transaction to mempool
	err = s.utxorpc.config.Mempool.AddTransaction(
		mempool.WithAPISubmission(ctx), txType, txRawBytes,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to add tx to mempool: %w", err)
	}
	resp.Ref = txHash.Bytes()
	return connect.NewResponse(resp), nil
}

// WaitForTx subscribes to committed transaction events and streams confirmation
// responses for the requested transaction hashes. It blocks until all
// requested transactions are confirmed, the server-side timeout expires, or
// the client disconnects.
func (s *submitServiceServer) WaitForTx(
	ctx context.Context,
	req *connect.Request[submit.WaitForTxRequest],
	stream *connect.ServerStream[submit.WaitForTxResponse],
) error {
	ref := req.Msg.GetRef() // [][]byte
	if err := validateWaitForTxReferenceCount(
		len(ref),
		s.utxorpc.config.MaxTxRefs,
	); err != nil {
		return err
	}
	for i, hash := range ref {
		if len(hash) != len(lcommon.Blake2b256{}) {
			return connect.NewError(
				connect.CodeInvalidArgument,
				fmt.Errorf(
					"transaction reference at index %d must be 32 bytes, got %d",
					i,
					len(hash),
				),
			)
		}
	}
	release, err := s.utxorpc.admitStream(req.Peer())
	if err != nil {
		return err
	}
	defer release()

	s.utxorpc.config.Logger.Info(
		fmt.Sprintf(
			"Received WaitForTx request with %d transactions",
			len(ref),
		),
	)
	return s.waitForTx(ctx, ref, stream.Send)
}

func (s *submitServiceServer) waitForTx(
	ctx context.Context,
	ref [][]byte,
	send func(*submit.WaitForTxResponse) error,
) error {
	if err := validateWaitForTxReferenceCount(
		len(ref),
		s.utxorpc.config.MaxTxRefs,
	); err != nil {
		return err
	}
	if len(ref) == 0 {
		return nil
	}

	// Build a set of pending transaction hashes for O(1) lookup.
	var pendingMu sync.Mutex
	pending := make(map[string][]byte, len(ref))
	uniqueRefs := make([][]byte, 0, len(ref))
	for _, r := range ref {
		hash := hex.EncodeToString(r)
		if _, exists := pending[hash]; exists {
			continue
		}
		pending[hash] = r
		uniqueRefs = append(uniqueRefs, r)
	}
	confirmationTarget := len(pending)
	confirmations := make(chan waitForTxConfirmation, confirmationTarget)
	queueConfirmation := func(hash string) {
		pendingMu.Lock()
		refBytes, found := pending[hash]
		if !found {
			pendingMu.Unlock()
			return
		}
		// Each unique reference is queued at most once. The channel has one
		// slot per unique reference, so this enqueue cannot block.
		delete(pending, hash)
		pendingMu.Unlock()
		confirmations <- waitForTxConfirmation{
			ref:  refBytes,
			hash: hash,
		}
	}

	// One deadline covers the durable lookups and the wait that follows.
	serverTimeout := s.utxorpc.config.ServerTimeout
	waitCtx, cancelWait := withOptionalTimeout(ctx, serverTimeout)
	defer cancelWait()

	subId := s.utxorpc.config.EventBus.SubscribeFunc(
		ledger.TransactionEventType,
		func(evt event.Event) {
			tx, ok := waitForTxConfirmedTransaction(evt.Data)
			if !ok {
				return
			}
			queueConfirmation(tx.Hash().String())
		},
	)
	if subId == 0 {
		return connect.NewError(
			connect.CodeUnavailable,
			errors.New("failed to subscribe to committed transaction events"),
		)
	}
	defer s.utxorpc.config.EventBus.UnsubscribeAndWait(
		ledger.TransactionEventType, subId,
	)

	// The subscription must exist before this durable-state lookup. A
	// transaction committed before subscription is found here, while one that
	// commits during the lookup is queued by the event callback. Both paths use
	// queueConfirmation so the same reference is emitted only once. Preserve
	// first-request order for references that are already committed.
	found, err := s.utxorpc.committedTransactionHashes(waitCtx, uniqueRefs)
	if err != nil {
		if waitCtx.Err() != nil {
			return waitForTxStopError(ctx, serverTimeout)
		}
		return fmt.Errorf("lookup committed transactions: %w", err)
	}
	for _, r := range uniqueRefs {
		if _, ok := found[string(r)]; ok {
			queueConfirmation(hex.EncodeToString(r))
		}
	}

	// The request goroutine is the sole stream sender. EventBus dispatch only
	// classifies and queues confirmations, so a slow client cannot stall it.
	confirmed := 0
	for confirmed < confirmationTarget {
		select {
		case confirmation := <-confirmations:
			err := send(&submit.WaitForTxResponse{
				Ref:   confirmation.ref,
				Stage: submit.Stage_STAGE_CONFIRMED,
			})
			if err != nil {
				if ctx.Err() != nil {
					s.utxorpc.config.Logger.Warn(
						"Client disconnected",
						"error", ctx.Err(),
					)
					return ctx.Err()
				}
				return err
			}
			confirmed++
			s.utxorpc.config.Logger.Debug(
				"Confirmation response sent",
				"transaction_hash", confirmation.hash,
			)
		case <-ctx.Done():
			s.utxorpc.config.Logger.Debug(
				"WaitForTx client disconnected",
			)
			return ctx.Err()
		case <-waitCtx.Done():
			if ctx.Err() == nil {
				s.utxorpc.config.Logger.Warn(
					"WaitForTx timed out",
					"timeout", serverTimeout,
					"pending", confirmationTarget-confirmed,
				)
			}
			return waitForTxStopError(ctx, serverTimeout)
		}
	}
	return nil
}

// committedTransactionHashes returns, keyed by raw hash bytes, the refs
// already applied on chain. Each store is read in one read transaction, so a
// stream costs at most two however many references it carries.
//
// The ledger's transaction index starts where the ledger did: one loaded from
// imported ledger state holds no transaction at or below the boundary, and in
// api storage mode nothing backfills it. The IndexerDB holds that history, so
// refs the ledger lacks are looked up there too, but only at or below the
// boundary. Above it the ledger applied every block itself, so an IndexerDB
// row the ledger's index lacks is from a block the ledger rolled back and the
// indexer has not yet: confirming it would report a transaction that is not on
// chain, and a confirmation cannot be withdrawn.
func (u *Utxorpc) committedTransactionHashes(
	ctx context.Context,
	refs [][]byte,
) (map[string]struct{}, error) {
	found := make(map[string]struct{}, len(refs))
	if isNilInterface(u.config.LedgerState) {
		return found, nil
	}
	committed, err := u.config.LedgerState.ExistingTransactionHashes(
		ctx,
		refs,
	)
	if err != nil {
		return nil, err
	}
	for _, h := range committed {
		found[string(h)] = struct{}{}
	}
	history, ok := u.queryDB().(committedTransactionLookup)
	if !ok || len(found) == len(refs) {
		return found, nil
	}
	boundary := u.config.LedgerState.ImportedLedgerStateBoundarySlot()
	if boundary == 0 {
		return found, nil
	}
	missing := make([][]byte, 0, len(refs)-len(found))
	for _, r := range refs {
		if _, ok := found[string(r)]; !ok {
			missing = append(missing, r)
		}
	}
	slots, err := history.CommittedTransactionSlots(ctx, missing)
	if err != nil {
		return nil, err
	}
	for h, slot := range slots {
		if slot <= boundary {
			found[h] = struct{}{}
		}
	}
	return found, nil
}

func validateWaitForTxReferenceCount(count, maxRefs int) error {
	if maxRefs <= 0 || count <= maxRefs {
		return nil
	}
	return connect.NewError(
		connect.CodeInvalidArgument,
		fmt.Errorf("too many transaction references: more than %d", maxRefs),
	)
}

// waitForTxStopError reports why a WaitForTx wait ended: the client's own
// context, or the server-side deadline.
func waitForTxStopError(
	ctx context.Context,
	timeout time.Duration,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return connect.NewError(
		connect.CodeDeadlineExceeded,
		fmt.Errorf("wait for tx timed out after %s", timeout),
	)
}

// EvalTx
func (s *submitServiceServer) EvalTx(
	ctx context.Context,
	req *connect.Request[submit.EvalTxRequest],
) (*connect.Response[submit.EvalTxResponse], error) {
	release, err := s.utxorpc.admitEvalRequest(req.Peer())
	if err != nil {
		return nil, err
	}
	defer release()
	s.utxorpc.config.Logger.Info("Got an EvalTx request")
	txRaw := req.Msg.GetTx()
	resp := &submit.EvalTxResponse{}

	txRawBytes := txRaw.GetRaw()
	if err := mempool.CheckSubmittedTxSize(
		s.utxorpc.config.Mempool, txRawBytes,
	); err != nil {
		return nil, fmt.Errorf("failed to evaluate tx: %w", err)
	}
	// Decode TX
	txType, err := safedecode.TransactionType(txRawBytes)
	if err != nil {
		return nil, fmt.Errorf(
			"could not parse transaction to determine type: %w",
			err,
		)
	}
	tx, err := safedecode.Transaction(txType, txRawBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse transaction CBOR: %w", err)
	}
	if tx == nil {
		return nil, errors.New("decoded transaction is nil")
	}
	// Evaluate TX
	evalCtx, traces := eras.WithScriptTraces(
		ledger.WithEvaluationSource(ctx, req.Peer().Addr),
	)
	fee, totalExUnits, redeemerExUnits, err := s.utxorpc.config.LedgerState.EvaluateTxContext(
		evalCtx,
		tx,
	)
	if errors.Is(err, ledger.ErrEvaluationBusy) {
		return nil, connect.NewError(connect.CodeUnavailable, err)
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}
	// A redeemer failure does not hide the redeemers that did evaluate, nor
	// the fee and total units cardano-node reports beside the errors.
	type redeemerError = *eras.RedeemerEvaluationError
	redeemerFailure, isRedeemerFailure := errors.AsType[redeemerError](err)
	if isRedeemerFailure {
		redeemerExUnits = redeemerFailure.Evaluated
		fee = redeemerFailure.Fee
		totalExUnits = redeemerFailure.ExUnits
	}
	// Populate response
	redeemerData := redeemerDataByKey(tx)
	// cardano-node lists redeemers in (purpose, index) order; ranging over
	// the map alone would order them differently on every call.
	redeemerKeys := slices.SortedFunc(
		maps.Keys(redeemerExUnits),
		compareRedeemerKeys,
	)
	tmpRedeemers := make([]*cardano.Redeemer, 0, len(redeemerKeys))
	for _, key := range redeemerKeys {
		val := redeemerExUnits[key]
		purpose := cardano.RedeemerPurpose(key.Tag + 1)
		if _, ok := cardano.RedeemerPurpose_name[int32(purpose)]; !ok {
			continue
		}
		r := &cardano.Redeemer{
			// gouroboros tags are 0-based; UTxO RPC values start at 1.
			Purpose: purpose,
			Index:   key.Index,
			ExUnits: &cardano.ExUnits{
				Steps:  uint64(val.Steps),  // nolint:gosec
				Memory: uint64(val.Memory), // nolint:gosec
			},
		}
		if datum, ok := redeemerData[key]; ok {
			r.OriginalCbor = datum.Cbor()
			if datum.Data != nil {
				payload, payloadErr := plutusDataToCardano(datum.Data)
				if payloadErr != nil {
					s.utxorpc.config.Logger.Warn(
						"Could not map redeemer Plutus data",
						"error",
						payloadErr,
					)
				} else {
					r.Payload = payload
				}
			}
		}
		tmpRedeemers = append(tmpRedeemers, r)
	}
	var txEval *cardano.TxEval
	switch {
	case isRedeemerFailure:
		evalErrors, evalErr := s.redeemerEvalErrors(redeemerFailure)
		if evalErr != nil {
			return nil, evalErr
		}
		txEval = evaluatedTxEval(fee, totalExUnits, tmpRedeemers)
		txEval.Errors = evalErrors
		if txEval.Traces, err = s.evalTraces(traces.Logs()); err != nil {
			return nil, err
		}
	case err != nil:
		txEval = &cardano.TxEval{
			Errors: []*cardano.EvalError{
				{
					Msg: err.Error(),
				},
			},
		}
		if txEval.Traces, err = s.evalTraces(traces.Logs()); err != nil {
			return nil, err
		}
	default:
		txEval = evaluatedTxEval(fee, totalExUnits, tmpRedeemers)
		if txEval.Traces, err = s.evalTraces(traces.Logs()); err != nil {
			return nil, err
		}
	}
	resp.Report = &submit.AnyChainEval{
		Chain: &submit.AnyChainEval_Cardano{
			Cardano: txEval,
		},
	}
	return connect.NewResponse(resp), nil
}

// evaluatedTxEval is the report of an evaluation that reached every
// redeemer, with its minimum fee and the succeeded redeemers' total units.
func evaluatedTxEval(
	fee uint64,
	totalExUnits lcommon.ExUnits,
	redeemers []*cardano.Redeemer,
) *cardano.TxEval {
	var feeBigInt *cardano.BigInt
	if fee <= math.MaxInt64 {
		feeBigInt = &cardano.BigInt{
			BigInt: &cardano.BigInt_Int{
				Int: int64(fee),
			},
		}
	} else {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, fee)
		feeBigInt = &cardano.BigInt{
			BigInt: &cardano.BigInt_BigUInt{
				BigUInt: buf,
			},
		}
	}
	return &cardano.TxEval{
		Fee: feeBigInt,
		ExUnits: &cardano.ExUnits{
			Steps:  uint64(totalExUnits.Steps),  // nolint:gosec
			Memory: uint64(totalExUnits.Memory), // nolint:gosec
		},
		Redeemers: redeemers,
	}
}

// redeemerEvalErrors lists one EvalError per failed redeemer. The v1alpha
// EvalError has only a message, which names the redeemer; a v1beta service
// also sets the error's purpose and index. A guarding redeemer has no v1beta
// purpose, so its error carries neither and is identified by message alone.
func (s *submitServiceServer) redeemerEvalErrors(
	failure *eras.RedeemerEvaluationError,
) ([]*cardano.EvalError, error) {
	ret := make([]*cardano.EvalError, 0, len(failure.Failures))
	for _, f := range failure.Failures {
		evalErr := &cardano.EvalError{Msg: f.Error()}
		if s.version == wireV1Beta {
			if purpose, err := betaRedeemerPurpose(f.Key.Tag); err == nil {
				if err := addUnknown(evalErr, &betacardano.EvalReport{
					Purpose: &purpose,
					Index:   &f.Key.Index,
				}); err != nil {
					return nil, fmt.Errorf("v1beta eval error fields: %w", err)
				}
			}
		}
		ret = append(ret, evalErr)
	}
	return ret, nil
}

// compareRedeemerKeys orders redeemers by purpose, then index, as
// cardano-node lists them.
func compareRedeemerKeys(a, b lcommon.RedeemerKey) int {
	return cmp.Or(
		cmp.Compare(a.Tag, b.Tag),
		cmp.Compare(a.Index, b.Index),
	)
}

// evalTraceFieldNumber is the field number of TxEval's traces, which the
// v1alpha and v1beta messages share.
var evalTraceFieldNumber = (&cardano.TxEval{}).ProtoReflect().Descriptor().
	Fields().ByName("traces").Number()

// evalTraces lists the scripts' trace messages in redeemer order, each
// redeemer's in emission order. The v1alpha EvalTrace has only a message; a
// v1beta service also sets the trace's purpose and index, which a guarding
// redeemer lacks, as redeemerEvalErrors does for errors. When MaxResponseBytes
// is set, the list is cut before the first trace whose encoding within the
// report would take it past that limit, so it stays an ordered prefix and
// never drops a trace from the middle.
func (s *submitServiceServer) evalTraces(
	logs map[lcommon.RedeemerKey][]string,
) ([]*cardano.EvalTrace, error) {
	limit := s.utxorpc.responseByteLimit()
	var ret []*cardano.EvalTrace
	var used int64
	for _, key := range slices.SortedFunc(maps.Keys(logs), compareRedeemerKeys) {
		purpose, purposeErr := betaRedeemerPurpose(key.Tag)
		for _, msg := range logs[key] {
			trace := &cardano.EvalTrace{Msg: msg}
			if s.version == wireV1Beta && purposeErr == nil {
				if err := addUnknown(trace, &betacardano.EvalReport{
					Purpose: &purpose,
					Index:   &key.Index,
				}); err != nil {
					return nil, fmt.Errorf("v1beta eval trace fields: %w", err)
				}
			}
			used += int64(protowire.SizeTag(evalTraceFieldNumber) +
				protowire.SizeBytes(proto.Size(trace)))
			if used > limit {
				s.utxorpc.config.Logger.Warn(
					"Truncated EvalTx script traces",
					"returned", len(ret),
					"limit_bytes", limit,
				)
				return ret, nil
			}
			ret = append(ret, trace)
		}
	}
	return ret, nil
}

// ReadMempool returns a bounded prefix of the mempool snapshot. The request
// carries no cursor, so the result is capped at MaxMempoolItems transactions
// and MaxResponseBytes of CBOR rather than refused; the prefix keeps the
// mempool's own ordering, so a dependent transaction is never returned without
// its parents.
func (s *submitServiceServer) ReadMempool(
	ctx context.Context,
	req *connect.Request[submit.ReadMempoolRequest],
) (*connect.Response[submit.ReadMempoolResponse], error) {
	release, err := s.utxorpc.acquireBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	resp := &submit.ReadMempoolResponse{}

	txs, total := s.utxorpc.config.Mempool.TransactionsBounded(
		s.utxorpc.config.MaxMempoolItems,
		s.utxorpc.config.MaxResponseBytes,
	)
	s.utxorpc.config.Logger.Info(
		"Got a ReadMempool request",
		"returned", len(txs),
		"pool_size", total,
		"truncated", len(txs) < total,
	)
	mempoolItems := make([]*submit.TxInMempool, 0, len(txs))
	for _, tx := range txs {
		mempoolItems = append(
			mempoolItems,
			s.mempoolTxRecord(tx.Hash, tx.Type, tx.Cbor, nil),
		)
	}
	resp.Items = mempoolItems

	return connect.NewResponse(resp), nil
}

// mempoolTxRecord builds the TxInMempool for a pooled transaction, decoding
// txCbor with the era the pool recorded unless the caller already holds the
// decoded tx. The pool admitted these bytes, so decoding normally succeeds;
// if decoding or conversion fails the item is still reported, referenced by
// the pool's hash and without a parsed form, so a snapshot never silently
// omits a pooled transaction.
func (s *submitServiceServer) mempoolTxRecord(
	hash string,
	txType uint,
	txCbor []byte,
	tx gledger.Transaction,
) *submit.TxInMempool {
	record := &submit.TxInMempool{
		NativeBytes: txCbor,
		Stage:       submit.Stage_STAGE_MEMPOOL,
	}
	if ref, err := hex.DecodeString(hash); err == nil &&
		len(ref) == len(lcommon.Blake2b256{}) {
		record.Ref = ref
	}
	if tx == nil {
		decoded, err := safedecode.Transaction(txType, txCbor)
		if err != nil || decoded == nil {
			s.utxorpc.config.Logger.Warn(
				"failed to decode mempool transaction",
				"hash", hash,
				"error", err,
			)
			return record
		}
		tx = decoded
	}
	record.Ref = tx.Hash().Bytes()
	parsed, err := convertMempoolTx(s.version, tx)
	if err != nil {
		s.utxorpc.config.Logger.Warn(
			"failed to convert mempool transaction",
			"hash", hash,
			"error", err,
		)
		return record
	}
	record.ParsedState = &submit.TxInMempool_Cardano{Cardano: parsed}
	return record
}

// convertMempoolTx converts a pooled transaction, reporting a panic inside the
// conversion as an error. The transaction stays in the pool, so a panic left
// to unwind would fail every ReadMempool until it leaves; as an error, the
// item falls back to its reference and native bytes like a decode failure.
func convertMempoolTx(
	version wireVersion,
	tx gledger.Transaction,
) (ret *cardano.Tx, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			ret = nil
			err = fmt.Errorf("convert transaction: panic: %v", recovered)
		}
	}()
	return version.cardanoTx(tx)
}

// WatchMempool subscribes to mempool add-transaction events and streams
// matching transactions to the client. It blocks until the client
// disconnects. The event callback only decodes, matches and queues; this
// goroutine is the sole stream sender.
func (s *submitServiceServer) WatchMempool(
	ctx context.Context,
	req *connect.Request[submit.WatchMempoolRequest],
	stream *connect.ServerStream[submit.WatchMempoolResponse],
) error {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&submit.TxInMempool{},
		s.version,
	)
	if err != nil {
		return err
	}
	release, err := s.utxorpc.admitStream(req.Peer())
	if err != nil {
		return err
	}
	defer release()

	predicate := req.Msg.GetPredicate() // Predicate
	fieldMask := req.Msg.GetFieldMask()

	s.utxorpc.config.Logger.Info(
		"Got a WatchMempool request",
		"has_predicate", predicate != nil,
		"field_mask_paths", len(fieldMask.GetPaths()),
	)

	var predTree *txPredicateNode
	if predicate != nil {
		remaining := s.utxorpc.predicateNodeBudget()
		if !predicateProtoWithinBudget(
			predicate,
			isNilPtr[submit.TxPredicate],
			&remaining,
			0,
		) {
			return predicateBudgetError(s.utxorpc.config.MaxPredicateNodes)
		}
		predTree = txPredicateFromSubmit(predicate)
	}
	queue := newMempoolStreamQueue(s.utxorpc.config.MaxMempoolWatchQueue)
	// Carries a slow-consumer refusal from the event handler.
	errCh := make(chan error, 1)
	// item decodes a pool transaction and returns its response, or nil when
	// the predicate does not select it.
	item := func(
		hash string,
		txType uint,
		txRawBytes []byte,
	) *submit.WatchMempoolResponse {
		tx, err := safedecode.Transaction(txType, txRawBytes)
		if err != nil {
			s.utxorpc.config.Logger.Error(
				"failed to decode tx in WatchMempool",
				"error", err,
			)
			return nil
		}
		if tx == nil {
			s.utxorpc.config.Logger.Error(
				"decoded transaction is nil in WatchMempool",
			)
			return nil
		}
		if predicate != nil && !s.utxorpc.matchTxPredicateNode(
			tx,
			predTree,
			s.utxorpc.newTxInputSource(ctx, nil),
		) {
			return nil
		}
		record := s.mempoolTxRecord(hash, txType, txRawBytes, tx)
		mask.apply(record)
		return &submit.WatchMempoolResponse{Tx: record}
	}
	offer := func(resp *submit.WatchMempoolResponse) {
		if resp == nil {
			return
		}
		if err := queue.offer(resp); err != nil {
			select {
			case errCh <- err:
			default:
			}
		}
	}

	// The stream subscribes before it reads the pool, so a transaction
	// admitted in between is in the read, its event, or both. Events that
	// arrive before the read are held until it is taken; then an event whose
	// admission number the read holds is dropped. Admission numbers are never
	// reused, so each event is checked against the read once, and one for a
	// transaction that left the pool before the read is still sent.
	var (
		gateMu   sync.Mutex
		gateOpen bool
		held     []mempool.AddTransactionEvent
		inRead   map[uint64]struct{}
	)
	admit := func(addEvt mempool.AddTransactionEvent) {
		if _, ok := inRead[addEvt.Seq]; ok {
			delete(inRead, addEvt.Seq)
			return
		}
		txType, err := safedecode.TransactionType(addEvt.Body)
		if err != nil {
			s.utxorpc.config.Logger.Error(
				"failed to determine tx type",
				"error", err,
			)
			return
		}
		offer(item(addEvt.Hash, txType, addEvt.Body))
	}
	subId := s.utxorpc.config.EventBus.SubscribeFunc(
		mempool.AddTransactionEventType,
		func(evt event.Event) {
			defer func() {
				if r := recover(); r != nil {
					s.utxorpc.config.Logger.Error(
						"panic in WatchMempool event handler",
						"panic",
						r,
					)
				}
			}()
			addEvt, ok := evt.Data.(mempool.AddTransactionEvent)
			if !ok {
				return
			}
			gateMu.Lock()
			defer gateMu.Unlock()
			if !gateOpen {
				held = append(held, addEvt)
				return
			}
			admit(addEvt)
		},
	)
	defer s.utxorpc.config.EventBus.Unsubscribe(
		mempool.AddTransactionEventType,
		subId,
	)

	pool, _ := s.utxorpc.config.Mempool.TransactionsBounded(0, 0)
	slices.SortFunc(pool, func(a, b mempool.MempoolTransaction) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	gateMu.Lock()
	inRead = make(map[uint64]struct{}, len(pool))
	for _, tx := range pool {
		inRead[tx.Seq] = struct{}{}
	}
	gateOpen = true
	for _, addEvt := range held {
		if ctx.Err() != nil {
			break
		}
		admit(addEvt)
	}
	held = nil
	gateMu.Unlock()
	// New transactions queue while the pool is sent, so they follow it.
	for _, tx := range pool {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		resp := item(tx.Hash, tx.Type, tx.Cbor)
		if resp == nil {
			continue
		}
		if err := stream.Send(resp); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}

	for {
		select {
		case <-queue.notify:
			for resp := queue.pop(); resp != nil; resp = queue.pop() {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := stream.Send(resp); err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					return err
				}
			}
		case err := <-errCh:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		case <-ctx.Done():
			s.utxorpc.config.Logger.Debug(
				"WatchMempool client disconnected",
			)
			return ctx.Err()
		}
	}
}

// matchesTxPattern classifies a tx against a Cardano TxPattern.
// predUnevaluable is returned when the filter cannot be applied, such as when
// an input the pattern reads cannot be resolved, so composite not() does not
// treat it as a definite non-match. Address bytes that no address can equal
// are a definite non-match.
//
// Set fields are combined with AND: consumes ∧ produces ∧ has_address ∧
// mints_asset ∧ moves_asset ∧ has_certificate (each present sub-pattern must
// match).
func (u *Utxorpc) matchesTxPatternWithLookup(
	tx gledger.Transaction,
	pattern *cardano.TxPattern,
	lookup spentOutputLookup,
) predOutcome {
	if pattern == nil {
		return predUnevaluable
	}
	var parts []predOutcome
	if p := pattern.GetConsumes(); p != nil {
		parts = append(parts, u.matchConsumesWithLookup(tx, p, lookup))
	}
	if p := pattern.GetProduces(); p != nil {
		parts = append(parts, u.txPatternMatchProduces(tx, p))
	}
	if pattern.GetHasAddress() != nil {
		parts = append(parts, u.txPatternMatchHasAddress(tx, pattern, lookup))
	}
	if p := pattern.GetMintsAsset(); p != nil {
		parts = append(parts, txPatternMatchMint(tx, p))
	}
	if p := pattern.GetMovesAsset(); p != nil {
		parts = append(parts, u.txPatternMatchAsset(tx, p, lookup))
	}
	if p := pattern.GetHasCertificate(); p != nil {
		parts = append(parts, u.txPatternMatchHasCertificate(tx, p))
	}
	return combineANDBranches(parts)
}

type spentOutputLookup func(
	gledger.TransactionInput,
) (gledger.TransactionOutput, error)

type spentOutputLookupResult struct {
	output gledger.TransactionOutput
	err    error
}

type spentOutputRef struct {
	id    lcommon.Blake2b256
	index uint32
}

func cacheSpentOutputLookup(lookup spentOutputLookup) spentOutputLookup {
	cache := make(map[spentOutputRef]spentOutputLookupResult)
	return func(input gledger.TransactionInput) (gledger.TransactionOutput, error) {
		ref := spentOutputRef{id: input.Id(), index: input.Index()}
		if result, ok := cache[ref]; ok {
			return result.output, result.err
		}
		output, err := lookup(input)
		cache[ref] = spentOutputLookupResult{output: output, err: err}
		return output, err
	}
}

func (u *Utxorpc) matchConsumesWithLookup(
	tx gledger.Transaction,
	pat *cardano.TxOutputPattern,
	lookup func(gledger.TransactionInput) (gledger.TransactionOutput, error),
) predOutcome {
	if addressPatternUnsatisfiable(pat.GetAddress()) {
		return predNoMatch
	}
	var sawUnevaluable bool
	for _, in := range tx.Consumed() {
		out, err := lookup(in)
		if err != nil {
			sawUnevaluable = true
			continue
		}
		switch u.txOutputPatternMatches(out, pat) {
		case predMatch:
			return predMatch
		case predUnevaluable:
			sawUnevaluable = true
		case predNoMatch:
		}
	}
	if sawUnevaluable {
		return predUnevaluable
	}
	return predNoMatch
}

func (u *Utxorpc) txPatternMatchProduces(
	tx gledger.Transaction,
	pat *cardano.TxOutputPattern,
) predOutcome {
	// Body outputs only; collateral return is not part of "produces" here.
	outs := tx.Outputs()
	var sawUnevaluable bool
	for _, out := range outs {
		switch u.txOutputPatternMatches(out, pat) {
		case predMatch:
			return predMatch
		case predUnevaluable:
			sawUnevaluable = true
		case predNoMatch:
		}
	}
	if sawUnevaluable {
		return predUnevaluable
	}
	return predNoMatch
}

// txOutputPatternMatches tests one ledger output against TxOutputPattern
// (optional AddressPattern + optional AssetPattern; both must hold when set).
func (u *Utxorpc) txOutputPatternMatches(
	out gledger.TransactionOutput,
	pat *cardano.TxOutputPattern,
) predOutcome {
	if pat == nil {
		return predUnevaluable
	}
	addrPat := pat.GetAddress()
	assetPat := pat.GetAsset()
	if addrPat == nil && assetPat == nil {
		return predMatch
	}
	parts := make([]predOutcome, 0, 2)
	if addrPat != nil {
		addrMatch := u.addressPatternMatchesOutput(out, addrPat)
		parts = append(parts, addrMatch)
	}
	if assetPat != nil {
		assetMatch := u.txOutputHasAssetPattern(out, assetPat)
		if assetMatch {
			parts = append(parts, predMatch)
		} else {
			parts = append(parts, predNoMatch)
		}
	}
	return combineANDBranches(parts)
}

// addressPatternMatchesOutput matches out's address against every field ap
// sets. As in cardano-node's matchesAddressPatternBytes, a field whose bytes
// cannot equal any address component, such as a part that is not 28 bytes or
// an exact address that does not decode, is a non-match rather than an error,
// so not() of it matches.
func (u *Utxorpc) addressPatternMatchesOutput(
	out gledger.TransactionOutput,
	ap *cardano.AddressPattern,
) predOutcome {
	if ap == nil {
		return predUnevaluable
	}
	if !addressPatternHasConstraint(ap) {
		return predMatch
	}
	addr := out.Address()
	if b := ap.GetExactAddress(); len(b) > 0 {
		patAddr, err := lcommon.NewAddressFromBytes(b)
		if err != nil || addr.String() != patAddr.String() {
			return predNoMatch
		}
	}
	if b := ap.GetPaymentPart(); len(b) > 0 {
		if !addressHasPaymentPart(addr) ||
			!bytes.Equal(addr.PaymentKeyHash().Bytes(), b) {
			return predNoMatch
		}
	}
	if b := ap.GetDelegationPart(); len(b) > 0 {
		if !addressHasDelegationPart(addr) ||
			!bytes.Equal(addr.StakeKeyHash().Bytes(), b) {
			return predNoMatch
		}
	}
	return predMatch
}

// addressPatternHasConstraint reports whether ap sets any field. Empty bytes
// do not constrain the address, as in the cardano-node matcher, so a pattern
// with no field set matches every address.
func addressPatternHasConstraint(ap *cardano.AddressPattern) bool {
	return len(ap.GetExactAddress()) > 0 ||
		len(ap.GetPaymentPart()) > 0 ||
		len(ap.GetDelegationPart()) > 0
}

// addressPatternUnsatisfiable reports whether ap sets a field no address can
// equal: a part that is not 28 bytes or an exact address that does not
// decode. Such a pattern is a non-match for every output, so a matcher can
// decide it without resolving any input.
func addressPatternUnsatisfiable(ap *cardano.AddressPattern) bool {
	if b := ap.GetPaymentPart(); len(b) > 0 &&
		len(b) != lcommon.AddressHashSize {
		return true
	}
	if b := ap.GetDelegationPart(); len(b) > 0 &&
		len(b) != lcommon.AddressHashSize {
		return true
	}
	if b := ap.GetExactAddress(); len(b) > 0 {
		if _, err := lcommon.NewAddressFromBytes(b); err != nil {
			return true
		}
	}
	return false
}

// addressHasPaymentPart reports whether a payment-part pattern can match addr.
// CIP-19 gives a Byron address no payment part, but gOuroboros reports its
// root as the payment key hash, so the root must not be compared.
func addressHasPaymentPart(addr lcommon.Address) bool {
	return addr.Type() != lcommon.AddressTypeByron
}

// addressHasDelegationPart reports whether a delegation-part pattern can match
// addr. An address with no stake credential (Byron, enterprise, pointer)
// reports zeros as its stake key hash, which must not be compared.
func addressHasDelegationPart(addr lcommon.Address) bool {
	_, ok := addr.StakeCredential()
	return ok
}

// txOutputHasAssetPattern reports whether the output holds an asset matching
// the pattern. An omitted policy id or asset name matches any value, as
// assetPatternFieldMatches describes.
func (u *Utxorpc) txOutputHasAssetPattern(
	out gledger.TransactionOutput,
	ap *cardano.AssetPattern,
) bool {
	if ap == nil {
		return true
	}
	assets := out.Assets()
	if assets == nil {
		return false
	}
	for _, policyID := range assets.Policies() {
		if !assetPatternFieldMatches(ap.GetPolicyId(), policyID.Bytes()) {
			continue
		}
		for _, asset := range assets.Assets(policyID) {
			if assetPatternFieldMatches(ap.GetAssetName(), asset) {
				return true
			}
		}
	}
	return false
}

// assetPatternFieldMatches compares one AssetPattern field with an asset's
// value. Both fields are optional proto3 bytes, which decode as empty when
// unset, so an empty field matches any value: a name-only pattern matches the
// name under every policy, and an empty pattern any native asset.
func assetPatternFieldMatches(want, got []byte) bool {
	return len(want) == 0 || bytes.Equal(want, got)
}

// txInputSource resolves the output each transaction input spends, whatever
// its spent state. It looks in the transactions of the blocks added to it,
// then the mempool, then the ledger, then the query database: a parent
// produced earlier in the same block, or one only the mempool holds, is not
// in the ledger yet, an input of a replayed transaction is usually spent
// already, and a parent in a rolled-back block is no longer in the ledger. A
// ledger bootstrapped from a Mithril snapshot has no record of a transaction
// from before the snapshot, so it cannot rebuild a spent output that
// transaction produced; the IndexerDB replays history from genesis and keeps
// spent output rows.
type txInputSource struct {
	u   *Utxorpc
	ctx context.Context
	// pending holds the added blocks whose outputs blockOutputs has not
	// indexed yet; they are indexed on the next lookup. A source with blocks
	// is used by one goroutine only.
	pending      [][]gledger.Transaction
	blockOutputs map[spentOutputRef]gledger.TransactionOutput
}

// newTxInputSource returns a source for transactions of block, or for
// transactions outside any block when block is nil.
func (u *Utxorpc) newTxInputSource(
	ctx context.Context,
	block []gledger.Transaction,
) *txInputSource {
	s := &txInputSource{u: u, ctx: ctx}
	s.addBlock(block)
	return s
}

// addBlock makes the outputs of block's transactions resolvable alongside
// those of the blocks added before it.
func (s *txInputSource) addBlock(block []gledger.Transaction) {
	if len(block) > 0 {
		s.pending = append(s.pending, block)
	}
}

func (s *txInputSource) lookup(
	in gledger.TransactionInput,
) (gledger.TransactionOutput, error) {
	ref := spentOutputRef{id: in.Id(), index: in.Index()}
	if out, ok := s.blockOutput(ref); ok {
		return out, nil
	}
	if mp := s.u.config.Mempool; mp != nil {
		if out, ok := mp.PendingOutput(ref.id, ref.index); ok {
			return out, nil
		}
	}
	out, err := s.u.ledgerOutput(s.ctx, ref)
	if err == nil {
		return out, nil
	}
	out, queryErr := s.u.queryDBOutput(s.ctx, ref)
	if queryErr == nil {
		return out, nil
	}
	// An unresolvable input makes its pattern unevaluable, which the
	// predicate result already reflects. Replaying history can hit this for
	// every transaction, so it is not worth more than a debug line.
	s.u.config.Logger.Debug(
		"transaction input not resolvable for predicate",
		"input", fmt.Sprintf("%s#%d", ref.id.String(), ref.index),
		"error", err,
		"query_database_error", queryErr,
	)
	return nil, err
}

func (s *txInputSource) blockOutput(
	ref spentOutputRef,
) (gledger.TransactionOutput, bool) {
	for _, block := range s.pending {
		if s.blockOutputs == nil {
			s.blockOutputs = make(
				map[spentOutputRef]gledger.TransactionOutput,
			)
		}
		for _, tx := range block {
			for _, utxo := range tx.Produced() {
				if utxo.Id == nil || utxo.Output == nil {
					continue
				}
				key := spentOutputRef{
					id:    utxo.Id.Id(),
					index: utxo.Id.Index(),
				}
				s.blockOutputs[key] = utxo.Output
			}
		}
	}
	clear(s.pending)
	s.pending = s.pending[:0]
	out, ok := s.blockOutputs[ref]
	return out, ok
}

func (u *Utxorpc) ledgerOutput(
	ctx context.Context,
	ref spentOutputRef,
) (gledger.TransactionOutput, error) {
	if u.config.LedgerState == nil {
		return nil, errors.New("ledger state not available")
	}
	rec, err := u.config.LedgerState.UtxoByRefIncludingSpent(
		ctx,
		ref.id.Bytes(),
		ref.index,
	)
	if err != nil {
		return nil, err
	}
	return decodeInputRecord(rec)
}

func (u *Utxorpc) queryDBOutput(
	ctx context.Context,
	ref spentOutputRef,
) (gledger.TransactionOutput, error) {
	db := u.queryDB()
	if db == nil {
		return nil, errors.New("query database not available")
	}
	rec, err := db.UtxoByRefIncludingSpent(ctx, ref.id.Bytes(), ref.index)
	if err != nil {
		return nil, err
	}
	return decodeInputRecord(rec)
}

func decodeInputRecord(rec *models.Utxo) (gledger.TransactionOutput, error) {
	if rec == nil {
		return nil, database.ErrUtxoNotFound
	}
	out, err := rec.Decode()
	if err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if out == nil {
		return nil, errors.New("decoded utxo is nil")
	}
	return out, nil
}

// collectOutputsForHasAddress returns outputs, collateral return, and UTxOs
// resolved from regular and collateral inputs. Reference inputs are left out,
// as cardano-node's txAddresses leaves them out: reading a reference script or
// datum held at an address does not involve the transaction with it.
func (u *Utxorpc) collectOutputsForHasAddress(
	tx gledger.Transaction,
	lookup spentOutputLookup,
) ([]gledger.TransactionOutput, bool) {
	var sawUnevaluable bool
	utxos := make([]gledger.TransactionOutput, 0, len(tx.Outputs())+8)
	utxos = append(utxos, tx.Outputs()...)
	if cr := tx.CollateralReturn(); cr != nil {
		utxos = append(utxos, cr)
	}
	txInputs := tx.Inputs()
	collateral := tx.Collateral()
	inputs := make(
		[]gledger.TransactionInput,
		0,
		len(txInputs)+len(collateral),
	)
	inputs = append(inputs, txInputs...)
	inputs = append(inputs, collateral...)
	for _, input := range inputs {
		out, err := lookup(input)
		if err != nil {
			sawUnevaluable = true
			continue
		}
		utxos = append(utxos, out)
	}
	return utxos, sawUnevaluable
}

func (u *Utxorpc) txPatternMatchHasAddress(
	tx gledger.Transaction,
	pattern *cardano.TxPattern,
	lookup spentOutputLookup,
) predOutcome {
	addressPattern := pattern.GetHasAddress()
	if addressPattern == nil {
		return predUnevaluable
	}

	if addressPatternUnsatisfiable(addressPattern) {
		return predNoMatch
	}
	utxos, sawUnevaluable := u.collectOutputsForHasAddress(tx, lookup)

	for _, utxo := range utxos {
		st := u.addressPatternMatchesOutput(utxo, addressPattern)
		if st == predUnevaluable {
			sawUnevaluable = true
			continue
		}
		if st == predMatch {
			return predMatch
		}
	}
	if sawUnevaluable {
		return predUnevaluable
	}
	return predNoMatch
}

// txPatternMatchMint matches minting and burning from the signed mint field.
// An omitted policy id or asset name matches any value; the quantity must be
// nonzero.
func txPatternMatchMint(
	tx gledger.Transaction,
	pattern *cardano.AssetPattern,
) predOutcome {
	if pattern == nil {
		return predUnevaluable
	}
	mint := tx.AssetMint()
	if mint == nil {
		return predNoMatch
	}
	for _, policy := range mint.Policies() {
		if !assetPatternFieldMatches(pattern.GetPolicyId(), policy.Bytes()) {
			continue
		}
		for _, name := range mint.Assets(policy) {
			if !assetPatternFieldMatches(pattern.GetAssetName(), name) {
				continue
			}
			quantity := mint.Asset(policy, name)
			if quantity != nil && quantity.Sign() != 0 {
				return predMatch
			}
		}
	}
	return predNoMatch
}

// txPatternMatchAsset matches an asset the transaction moves: one held by an
// output it spends or creates. Consumed and Produced follow the validity flag,
// so a phase-2 invalid transaction moves its collateral inputs and collateral
// return rather than its regular inputs and outputs. Reference inputs are
// never considered: the transaction does not spend them, so an asset held only
// there is not moved.
func (u *Utxorpc) txPatternMatchAsset(
	tx gledger.Transaction,
	assetPattern *cardano.AssetPattern,
	lookup spentOutputLookup,
) predOutcome {
	if assetPattern == nil {
		return predUnevaluable
	}
	for _, utxo := range tx.Produced() {
		if utxo.Output != nil &&
			u.txOutputHasAssetPattern(utxo.Output, assetPattern) {
			return predMatch
		}
	}
	var sawUnevaluable bool
	for _, in := range tx.Consumed() {
		out, err := lookup(in)
		if err != nil {
			sawUnevaluable = true
			continue
		}
		if u.txOutputHasAssetPattern(out, assetPattern) {
			return predMatch
		}
	}
	if sawUnevaluable {
		return predUnevaluable
	}
	return predNoMatch
}
