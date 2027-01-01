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

package forging

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/fxamacker/cbor/v2"
)

// LeiosValidationReceipt attests to a successful ordered selection under the
// same full ledger semantics used to validate an announcement. Implementations
// must reject a changed publication, slot, header context, or transaction bytes.
type LeiosValidationReceipt interface {
	MatchesLeiosAnnouncement(
		context.Context,
		lcommon.BlockHeader,
		[]byte,
		[][]byte,
	) bool
}

// PreparedLeiosSelectionProvider validates candidates at the announcing slot,
// staging full ledger effects only when admit is called. The session is rolled
// back; its receipt is valid only while the ledger publication is unchanged.
// When the announcing ranking block also certifies an endorser block, the
// caller carries that closure in the context (WithLeiosCertifiedClosure): the
// provider applies the closure transactions its ledger state does not already
// hold, as the announcing block does, before selecting, and binds the receipt
// to the closure. The provider seeds the closure's UTxO effects into the
// caller's consumed and created maps on the first validation, so the caller
// must pass non-nil maps and reuse the same maps for every validation of the
// session.
type PreparedLeiosSelectionProvider interface {
	WithPreparedLeiosSelection(context.Context, []byte, uint64, func(
		validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		measure TxRefScriptSizeFunc,
		admit func([]byte) error,
		stillCurrent func() bool,
	) error) (LeiosValidationReceipt, error)
}

// PreparedLeiosTransaction is a decoded wire transaction owned by its ledger
// provider. Both views are read-only and must not be mutated by callers.
type PreparedLeiosTransaction interface {
	Transaction() lcommon.Transaction
	BlockTransactionCbor() []byte
}

// ParallelLeiosSelectionProvider separates pure decoding from ordered ledger
// work. prepare may be called by concurrent workers; every other callback must
// be called serially, and admit accepts only the last successfully validated
// token. Providers reject tokens they did not prepare themselves. As with
// PreparedLeiosSelectionProvider, the certified closure in the context seeds
// the caller's consumed and created maps on the first validation: they must be
// non-nil and the same maps for every validation of the session.
type ParallelLeiosSelectionProvider interface {
	WithParallelLeiosSelection(context.Context, []byte, uint64, func(
		prepare func([]byte) (PreparedLeiosTransaction, error),
		validate func(PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		measure TxRefScriptSizeFunc,
		admit func(PreparedLeiosTransaction) error,
		stillCurrent func() bool,
	) error) (LeiosValidationReceipt, error)
}

// LeiosPreparationReceipt checks the publication before an unsigned candidate
// is consumed. Announcement validation additionally checks the complete header
// context and transaction bytes through LeiosValidationReceipt.
type LeiosPreparationReceipt interface {
	LeiosValidationReceipt
	StillValidForParent(context.Context, []byte, uint64) bool
}

type leiosValidationReceiptKey struct{}

// WithLeiosValidationReceipt carries a local ledger-owned validation result to
// the announcement validator. Peer messages never supply this context value.
func WithLeiosValidationReceipt(
	ctx context.Context,
	receipt LeiosValidationReceipt,
) context.Context {
	return context.WithValue(ctx, leiosValidationReceiptKey{}, receipt)
}

// LeiosValidationReceiptFromContext returns a local prepared selection result.
func LeiosValidationReceiptFromContext(
	ctx context.Context,
) LeiosValidationReceipt {
	receipt, _ := ctx.Value(leiosValidationReceiptKey{}).(LeiosValidationReceipt)
	return receipt
}

func preparedLeiosResultCapacity(count int, limits leiosSelectionLimits) int {
	if limits.ranking != nil || limits.caps.maxRefs == 0 {
		return count
	}
	remaining := limits.caps.maxRefs
	for i := range count {
		if remaining == 0 {
			return i
		}
		remaining--
	}
	return count
}

func selectPreparedLeiosTransactions(
	ctx context.Context,
	txs []MempoolTransaction,
	provider PreparedLeiosSelectionProvider,
	limits leiosSelectionLimits,
	basis leiosSelectionBasis,
) ([]MempoolTransaction, []MempoolTransaction, bool, LeiosValidationReceipt, error) {
	ctx = withClosureBinding(ctx, basis)
	if parallel, ok := provider.(ParallelLeiosSelectionProvider); ok {
		return selectParallelPreparedLeiosTransactions(
			ctx,
			txs,
			parallel,
			limits,
			basis,
		)
	}
	resultCap := preparedLeiosResultCapacity(len(txs), limits)
	chosen := make([]MempoolTransaction, 0, resultCap)
	bodies := make([][]byte, 0, resultCap)
	rankingCount := 0
	truncated := false
	capacity := leiosEBCapacity{caps: limits.caps}
	rankingCapacity, err := newDijkstraRankingBlockCapacity(limits.ranking)
	if err != nil {
		return nil, nil, false, nil, err
	}
	selectingRanking := rankingCapacity != nil
	receipt, err := provider.WithPreparedLeiosSelection(
		ctx,
		basis.parentHash,
		basis.slot,
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			measure TxRefScriptSizeFunc,
			admit func([]byte) error,
			stillCurrent func() bool,
		) error {
			consumed := make(map[utxoref.Key]struct{})
			created := make(map[utxoref.Key]lcommon.Utxo)
			for _, candidate := range txs {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !stillCurrent() {
					return errTxValidationSnapshotChanged
				}
				if limits.expired() {
					truncated = true
					break
				}
				if basis.closure.applies(candidate.Hash) ||
					!validLeiosTransactionReference(candidate) {
					continue
				}
				raw, err := leiosBlockTransactionCbor(candidate.Cbor)
				if err != nil || !validLeiosTransactionSize(len(raw)) {
					continue
				}
				if selectingRanking && limits.ranking != nil &&
					uint64(len(candidate.Cbor)) > limits.ranking.maxTxSize {
					selectingRanking = false
				}
				var tx lcommon.Transaction
				err = guardTxValidation(
					candidate.Hash,
					basis.onTxValidationPanic,
					func() (err error) {
						tx, err = validate(raw, consumed, created)
						return err
					},
				)
				if err != nil {
					continue
				}
				if selectingRanking {
					refScriptBytes, measureErr := measure(
						tx,
						consumed,
						created,
					)
					if measureErr != nil {
						continue
					}
					fits, measureErr := rankingCapacity.admit(
						raw,
						tx,
						refScriptBytes,
					)
					if measureErr != nil {
						continue
					}
					if fits {
						if err := admit(raw); err != nil {
							return err
						}
						chosen = append(chosen, candidate)
						bodies = append(bodies, raw)
						rankingCount++
						updateLeiosSelectionOverlay(tx, consumed, created)
						continue
					}
					selectingRanking = false
				}
				size, err := leiosEBTxMeasure(
					tx,
					measure,
					consumed,
					created,
					limits.caps.aggregateBounded,
				)
				if err != nil {
					continue
				}
				if !capacity.admitMeasured(uint64(len(raw)), size) {
					break
				}
				if err := admit(raw); err != nil {
					return err
				}
				chosen = append(chosen, candidate)
				bodies = append(bodies, raw)
				updateLeiosSelectionOverlay(tx, consumed, created)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if !stillCurrent() {
				return errTxValidationSnapshotChanged
			}
			return nil
		},
	)
	// Cap the ranking views at the partition so appends cannot overwrite
	// endorser entries in the shared result storage.
	ranking := chosen[:rankingCount:rankingCount]
	selected := chosen[rankingCount:]
	rankingBodies := bodies[:rankingCount:rankingCount]
	endorserBodies := bodies[rankingCount:]
	if err == nil {
		if basis.preparedBodies != nil {
			*basis.preparedBodies = endorserBodies
		}
		if basis.rankingBodies != nil {
			*basis.rankingBodies = rankingBodies
		}
	}
	return ranking, selected, truncated, receipt, err
}

func selectParallelPreparedLeiosTransactions(
	ctx context.Context,
	txs []MempoolTransaction,
	provider ParallelLeiosSelectionProvider,
	limits leiosSelectionLimits,
	basis leiosSelectionBasis,
) ([]MempoolTransaction, []MempoolTransaction, bool, LeiosValidationReceipt, error) {
	ctx = withClosureBinding(ctx, basis)
	resultCap := preparedLeiosResultCapacity(len(txs), limits)
	chosen := make([]MempoolTransaction, 0, resultCap)
	bodies := make([][]byte, 0, resultCap)
	rankingCount := 0
	truncated := false
	capacity := leiosEBCapacity{caps: limits.caps}
	rankingCapacity, err := newDijkstraRankingBlockCapacity(limits.ranking)
	if err != nil {
		return nil, nil, false, nil, err
	}
	selectingRanking := rankingCapacity != nil
	receipt, err := provider.WithParallelLeiosSelection(
		ctx,
		basis.parentHash,
		basis.slot,
		func(
			prepare func([]byte) (PreparedLeiosTransaction, error),
			validate func(PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			measure TxRefScriptSizeFunc,
			admit func(PreparedLeiosTransaction) error,
			current func() bool,
		) error {
			preparation := newLeiosCandidatePreparation(txs, 0)
			defer preparation.close()
			preparation.expired = limits.expired
			preparation.prepare = func(candidate MempoolTransaction) (result preparedLeiosCandidate) {
				defer func() {
					if recovered := recover(); recovered != nil {
						result.err = fmt.Errorf(
							"prepare leios transaction: %v",
							recovered,
						)
					}
				}()
				result = prepareLeiosCandidateBytes(candidate)
				if result.err != nil {
					return result
				}
				result.prepared, result.err = prepare(result.blockTx)
				if result.err == nil {
					result.tx = result.prepared.Transaction()
					result.blockTx = result.prepared.BlockTransactionCbor()
				}
				return result
			}
			consumed := make(map[utxoref.Key]struct{})
			created := make(map[utxoref.Key]lcommon.Utxo)
			for range txs {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !current() {
					return errTxValidationSnapshotChanged
				}
				if limits.expired() {
					truncated = true
					break
				}
				candidate, err := preparation.next(ctx)
				if errors.Is(err, errLeiosPreparationExpired) {
					truncated = true
					break
				}
				if err != nil {
					return err
				}
				if !current() {
					return errTxValidationSnapshotChanged
				}
				if limits.expired() {
					truncated = true
					break
				}
				if candidate.err != nil ||
					basis.closure.applies(candidate.mempool.Hash) {
					continue
				}
				if selectingRanking && limits.ranking != nil &&
					uint64(
						len(candidate.mempool.Cbor),
					) > limits.ranking.maxTxSize {
					selectingRanking = false
				}
				var tx lcommon.Transaction
				err = guardTxValidation(
					candidate.mempool.Hash,
					basis.onTxValidationPanic,
					func() (err error) {
						tx, err = validate(
							candidate.prepared,
							consumed,
							created,
						)
						return err
					},
				)
				if err != nil {
					continue
				}
				if selectingRanking {
					refScriptBytes, measureErr := measure(
						tx,
						consumed,
						created,
					)
					if measureErr != nil {
						continue
					}
					fits, measureErr := rankingCapacity.admit(
						candidate.blockTx,
						tx,
						refScriptBytes,
					)
					if measureErr != nil {
						continue
					}
					if fits {
						if err := admit(candidate.prepared); err != nil {
							return err
						}
						chosen = append(chosen, candidate.mempool)
						bodies = append(bodies, candidate.blockTx)
						rankingCount++
						updateLeiosSelectionOverlay(tx, consumed, created)
						continue
					}
					selectingRanking = false
				}
				size, err := leiosEBTxMeasure(
					tx,
					measure,
					consumed,
					created,
					limits.caps.aggregateBounded,
				)
				if err != nil {
					continue
				}
				if !capacity.admitMeasured(
					uint64(len(candidate.blockTx)),
					size,
				) {
					break
				}
				if err := admit(candidate.prepared); err != nil {
					return err
				}
				chosen = append(chosen, candidate.mempool)
				bodies = append(bodies, candidate.blockTx)
				updateLeiosSelectionOverlay(tx, consumed, created)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if !current() {
				return errTxValidationSnapshotChanged
			}
			return nil
		},
	)
	// Cap the ranking views at the partition so appends cannot overwrite
	// endorser entries in the shared result storage.
	ranking := chosen[:rankingCount:rankingCount]
	selected := chosen[rankingCount:]
	rankingBodies := bodies[:rankingCount:rankingCount]
	endorserBodies := bodies[rankingCount:]
	if err == nil {
		if basis.preparedBodies != nil {
			*basis.preparedBodies = endorserBodies
		}
		if basis.rankingBodies != nil {
			*basis.rankingBodies = rankingBodies
		}
	}
	return ranking, selected, truncated, receipt, err
}

type dijkstraRankingBlockCapacity struct {
	limits         pparamsLimits
	bodySize       uint64
	txCount        int
	exUnits        lcommon.ExUnits
	refScriptBytes uint64
}

func newDijkstraRankingBlockCapacity(
	limits *pparamsLimits,
) (*dijkstraRankingBlockCapacity, error) {
	if limits == nil {
		return nil, nil
	}
	if limits.era != eraDijkstra {
		return nil, errors.New(
			"leios transaction partition requires Dijkstra protocol parameters",
		)
	}
	emptyBody, err := encodeDijkstraBlockBodyCbor(nil, nil)
	if err != nil {
		return nil, err
	}
	return &dijkstraRankingBlockCapacity{
		limits:   *limits,
		bodySize: uint64(len(emptyBody)),
	}, nil
}

// admit mirrors the Dijkstra builder's block-body, execution-unit, and
// aggregate reference-script limits. A false result ends the ranking prefix;
// the same candidate is then offered to the endorser-block capacity as the
// first transaction of the remainder.
func (c *dijkstraRankingBlockCapacity) admit(
	raw []byte,
	tx lcommon.Transaction,
	refScriptBytes uint64,
) (bool, error) {
	exUnits, err := eras.DeclaredExUnits(tx)
	if err != nil {
		return false, err
	}
	candidateExUnits, err := eras.SafeAddExUnits(c.exUnits, exUnits)
	if err != nil {
		return false, fmt.Errorf(
			"measure ranking-block execution units: %w",
			err,
		)
	}
	if candidateExUnits.Memory > c.limits.maxExUnits.Memory ||
		candidateExUnits.Steps > c.limits.maxExUnits.Steps {
		return false, nil
	}
	if refScriptBytes > math.MaxUint64-c.refScriptBytes ||
		c.refScriptBytes+refScriptBytes > c.limits.maxRefScriptSize {
		return false, nil
	}
	candidateBodySize := dijkstraBodySizeWithTransaction(
		c.bodySize,
		c.txCount,
		cbor.RawMessage(raw),
	)
	if candidateBodySize > c.limits.maxBlockSize {
		return false, nil
	}
	c.bodySize = candidateBodySize
	c.txCount++
	c.exUnits = candidateExUnits
	c.refScriptBytes += refScriptBytes
	return true, nil
}

func updateLeiosSelectionOverlay(
	tx lcommon.Transaction,
	consumed map[utxoref.Key]struct{},
	created map[utxoref.Key]lcommon.Utxo,
) {
	for _, input := range tx.Consumed() {
		consumed[utxoref.ForInput(input)] = struct{}{}
	}
	for _, output := range tx.Produced() {
		created[utxoref.ForUtxo(output)] = output
	}
}

type leiosCertifiedClosureKey struct{}

// WithLeiosCertifiedClosure carries the block_transaction bytes of the
// endorser block a locally built announcing block certifies, in closure order,
// to the announcement validator. The parent state a local announcement is
// checked on lacks the closure's effects, which every peer's state contains.
// Peer messages never supply this context value.
func WithLeiosCertifiedClosure(
	ctx context.Context,
	closure [][]byte,
) context.Context {
	return context.WithValue(ctx, leiosCertifiedClosureKey{}, closure)
}

// LeiosCertifiedClosureFromContext returns the certified closure transactions
// a local announcement validation must apply first, or nil.
func LeiosCertifiedClosureFromContext(ctx context.Context) [][]byte {
	closure, _ := ctx.Value(leiosCertifiedClosureKey{}).([][]byte)
	return closure
}

type leiosRankingBlockTransactionsKey struct{}

// WithLeiosRankingBlockTransactions carries the local announcing ranking
// block's transaction prefix. Peer validation already starts from the state
// after that block and never supplies this context value.
func WithLeiosRankingBlockTransactions(
	ctx context.Context,
	txs [][]byte,
) context.Context {
	return context.WithValue(ctx, leiosRankingBlockTransactionsKey{}, txs)
}

// LeiosRankingBlockTransactionsFromContext returns a local ranking-block
// prefix that must be applied before validating its announced endorser block.
func LeiosRankingBlockTransactionsFromContext(ctx context.Context) [][]byte {
	txs, _ := ctx.Value(leiosRankingBlockTransactionsKey{}).([][]byte)
	return txs
}

// withClosureBinding hands the certified closure the selection honours to a
// prepared selection provider, which applies it and binds its receipt to it.
func withClosureBinding(
	ctx context.Context,
	basis leiosSelectionBasis,
) context.Context {
	if basis.closure == nil {
		return ctx
	}
	return WithLeiosCertifiedClosure(ctx, basis.closure.raw)
}
