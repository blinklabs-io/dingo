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

package mempool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"maps"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/internal/txsize"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/utxoref"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	AddTransactionEventType    event.EventType = "mempool.add_tx"
	RemoveTransactionEventType event.EventType = "mempool.remove_tx"

	DefaultEvictionWatermark    = 0.0
	DefaultRejectionWatermark   = 1.0
	DefaultTransactionTTL       = 5 * time.Minute
	DefaultCleanupInterval      = 1 * time.Minute
	DefaultRevalidationDeltaCap = 64
	DefaultConsumerCacheSize    = 1024
	// DefaultMaxConcurrentSubmissions leaves one connection in SQLite's
	// default five-connection read pool available to chain and query work.
	DefaultMaxConcurrentSubmissions = 4
	defaultConsumerCacheShare       = 4
	// minConsumerCacheBytes floors the per-consumer relay cache budget derived
	// from MempoolCapacity when ConsumerCacheBytes is left at zero. NextTx
	// permanently skips any body whose size exceeds this budget, so an
	// unfloored default derived from a small MempoolCapacity silently and
	// permanently excludes ordinary transactions from relay to that consumer.
	// 16 KiB comfortably holds a typical single transaction body without
	// coupling the mempool package to a ledger protocol parameter. An
	// operator's explicit ConsumerCacheBytes is left as configured.
	minConsumerCacheBytes = 16 * 1024
	// defaultRevalidationJournalCap bounds the mutation journal a revalidation
	// pass may accumulate. A mempoolMutation is 40 bytes, so the backing slice
	// tops out near 42 MiB, and each entry additionally pins the transaction it
	// describes for the duration of the pass. A full drain of a cap-sized
	// journal measured 5.3 ms.
	defaultRevalidationJournalCap = 1 << 20
)

type AddTransactionEvent struct {
	Hash string
	Body []byte
	Type uint
	// Seq is the transaction's admission number, MempoolTransaction.Seq.
	Seq uint64
}

type RemoveTransactionEvent struct {
	Hash string
}

type MempoolTransaction struct {
	LastSeen time.Time
	Hash     string
	Cbor     []byte
	Type     uint
	// ExUnitsMemory and ExUnitsSteps are the memory and step budgets the
	// transaction's redeemers declare, summed over its witness sets.
	ExUnitsMemory uint64
	ExUnitsSteps  uint64
	// ReferenceScriptsBytes is the size of the reference scripts in the
	// outputs the transaction spends or references, counted per distinct
	// input as the ledger's txNonDistinctRefScriptsSize counts them. It is
	// measured from Conway on, as the reference mempool measures it, and
	// counts only the outputs admission could resolve: pool outputs, and
	// confirmed outputs when the validator resolves them.
	ReferenceScriptsBytes uint64
	// outputBytes is the CBOR the UTxO overlay retains with the decoded
	// outputs of this transaction, which decoding copies out of Cbor.
	outputBytes int64
	// Seq numbers the transaction in admission order. It increases with
	// every admission and is never reused, so a reader of a snapshot can
	// tell by Seq which AddTransactionEvent the snapshot already holds.
	Seq uint64
	// addresses are the addresses the pool indexes this transaction under.
	addresses []string
	selection *feeDensityMetadata
}

// retainedBytes is what the pool charges this transaction against its
// capacity: its own CBOR and the decoded outputs the UTxO overlay keeps. The
// address index and selection metadata are not charged, so capacity stays
// measured in CBOR; their heap cost is bounded by the inputs and outputs that
// CBOR carries.
func (tx *MempoolTransaction) retainedBytes() int64 {
	return int64(len(tx.Cbor)) + tx.outputBytes
}

// producedOutputBytes measures the CBOR carried by the outputs the UTxO
// overlay retains for a transaction producing produced.
func producedOutputBytes(produced []lcommon.Utxo) int64 {
	var total int64
	for _, utxo := range produced {
		if utxo.Output != nil {
			total += int64(len(utxo.Output.Cbor()))
		}
	}
	return total
}

// Consumer is the neutral per-connection transaction cursor used by
// TxSubmission.
type Consumer interface {
	NextTx(bool) *MempoolTransaction
	NextTxUntil(bool, <-chan struct{}) *MempoolTransaction
	GetTxFromCache(string) *MempoolTransaction
	ClearCache()
	RemoveTxFromCache(string)
	AcknowledgeOffered(count int)
}

// Service is the domain-owned mempool capability consumed by node wiring,
// networking, forging, ledger, and APIs.
type Service interface {
	AddTransaction(context.Context, uint, []byte) error
	GetTransaction(string) (MempoolTransaction, bool)
	// HasTransaction reports whether the pool holds the transaction without
	// copying it.
	HasTransaction(string) bool
	Transactions() []MempoolTransaction
	TransactionsBounded(
		maxItems int,
		maxBytes int64,
	) ([]MempoolTransaction, int)
	TransactionHashes(maxItems int) ([]string, int)
	RemoveTransaction(string)
	RemoveTxsByHash([]string)
	RemoveTxsConfirmedAt(slot uint64, hashes []string)
	NewConsumer(ouroboros.ConnectionId) Consumer
	RemoveConsumer(ouroboros.ConnectionId)
	FindConsumer(ouroboros.ConnectionId) Consumer
	CapacityBytes() int64
	// SizeBytes returns the bytes currently retained by pending
	// transactions, the figure capacity and admission limits are measured
	// against. It reads a maintained counter and does not walk the pool.
	SizeBytes() int64
	// PendingOutput returns an output produced by a pool transaction, or by
	// a confirmed one whose block the ledger has not applied yet, whether or
	// not another pool transaction spends it.
	PendingOutput(
		txId lcommon.Blake2b256,
		index uint32,
	) (lcommon.TransactionOutput, bool)
}

// TxValidator defines the interface for transaction validation needed by mempool.
type TxValidator interface {
	ValidateTx(tx gledger.Transaction) error
	ValidateTxWithOverlay(
		tx gledger.Transaction,
		consumedUtxos map[utxoref.Key]struct{},
		createdUtxos map[utxoref.Key]lcommon.Utxo,
		accounts *utxoref.StateOverlay,
	) error
}

// SubmittedTxTranslator optionally injects a transaction from an older era
// into the current ledger era before mempool validation. The translated type
// and bytes are what the pool retains for forging and transaction relay.
type SubmittedTxTranslator interface {
	TranslateSubmittedTx(gledger.Transaction) (gledger.Transaction, error)
}

type submittedTxValidationError struct {
	era uint
	err error
}

func (e *submittedTxValidationError) Error() string       { return e.err.Error() }
func (e *submittedTxValidationError) Unwrap() error       { return e.err }
func (e *submittedTxValidationError) SubmissionEra() uint { return e.era }

// CertifiedClosureProvider optionally resolves the certified endorser-block
// closure a Leios certifying ranking block applies. Such a block carries no
// transactions of its own, but the ledger applies its parent's announced
// endorser block with it, so those transactions are confirmed (and, on a
// rollback, unconfirmed) by the block exactly like a block's own. LedgerState
// implements this interface; a validator without it confirms only the
// transactions in the block body.
type CertifiedClosureProvider interface {
	CertifiedClosureTransactions(
		ctx context.Context,
		block gledger.Block,
	) ([]lcommon.Transaction, error)
}

// AppliedTipProvider optionally reports the tip of the chain the ledger has
// applied. The chain store announces a block before the ledger applies it;
// with this interface the mempool keeps the outputs of the pool transactions
// a block confirmed resolvable until the ledger's tip reaches that block, so
// their descendants are not judged against a ledger that does not yet hold
// them. A validation session opened after Tip returns must reflect at least
// that tip. LedgerState implements this interface; a validator without it
// releases confirmed transactions' outputs as soon as they leave the pool.
type AppliedTipProvider interface {
	Tip() ochainsync.Tip
}

// VisibleTipProvider optionally reports the applied tip the ledger shows
// local readers. It differs from AppliedTipProvider's Tip only while the
// ledger switches forks, when it is the tip from before the switch until the
// fork's blocks are applied. An empty pool reports it, so its snapshot never
// shows the fork's ancestor. LedgerState implements this interface.
type VisibleTipProvider interface {
	VisibleTip() ochainsync.Tip
}

// TxValidationSettledProvider optionally reports when a validation session
// that found the ledger state moving can become current again. A chain update
// is announced before the ledger applies its block, so the revalidation it
// starts often overlaps that application and cannot commit; the pool retries
// it when the returned channel closes instead of after the failure cooldown.
// The channel must close on the next ledger state publication or finished
// validation transition, and a caller obtains it before the attempt whose
// staleness it waits out. LedgerState implements this interface; without it
// such a revalidation is retried after the cooldown or the next chain update.
type TxValidationSettledProvider interface {
	TxValidationSettledChan() <-chan struct{}
}

// TxValidationSessionProvider optionally pins a batch of validations to one
// coherent ledger snapshot. LedgerState implements this interface; lightweight
// validators used by tests and alternate embeddings may continue to implement
// only TxValidator.
type TxValidationSessionProvider interface {
	WithTxValidationSession(context.Context, func(
		validate func(
			tx gledger.Transaction,
			consumedUtxos map[utxoref.Key]struct{},
			createdUtxos map[utxoref.Key]lcommon.Utxo,
			accounts *utxoref.StateOverlay,
		) error,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error) error
}

// MempoolTxValidationSessionProvider optionally pins a batch of validations
// to one coherent ledger snapshot, judged at the slot after the applied tip.
// When a validator implements it, the mempool uses it in place of
// TxValidationSessionProvider, whose session judges at the forging slot.
// LedgerState implements it.
type MempoolTxValidationSessionProvider interface {
	WithMempoolTxValidationSession(context.Context, func(
		validate func(
			tx gledger.Transaction,
			consumedUtxos map[utxoref.Key]struct{},
			createdUtxos map[utxoref.Key]lcommon.Utxo,
			accounts *utxoref.StateOverlay,
		) error,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error) error
}

// SignaturePreverifier optionally verifies a transaction's witness signatures
// ahead of its ledger validation and remembers the outcome, which validation
// then applies. It reads no ledger state and is safe for concurrent use.
type SignaturePreverifier interface {
	PreverifyTransactionSignatures(gledger.Transaction)
}

// TxSizeLimitProvider optionally reports the MaxTxSize ledger validation
// applies to a transaction of a given era, so admission can refuse an
// oversized submission before constructing the ledger transaction, taking the
// mutation gate, or running ledger rules. LedgerState implements it; validators
// that do not simply skip the early check and rely on the ledger's own rule.
type TxSizeLimitProvider interface {
	// MaxTxSize returns the MaxTxSize the ledger would apply to a transaction
	// of era txType, and whether it is known. It must report false rather
	// than a smaller limit than the ledger would apply, so the early check
	// never refuses what the ledger rule accepts.
	MaxTxSize(txType uint) (uint, bool)
}

// CurrentTxSizeLimitProvider optionally reports the current era's
// transaction type and the MaxTxSize ledger validation applies to it, under
// the same contract as TxSizeLimitProvider. LedgerState implements it.
type CurrentTxSizeLimitProvider interface {
	CurrentTxSizeLimit() (txType uint, maxSize uint, known bool)
}

// TxExUnitsLimitChecker optionally applies the ledger's per-transaction
// execution-unit limit (ExUnitsTooBigUTxO) to a decoded submission before the
// mutation gate or any other ledger rule. The reference mempool measures a
// transaction before applying the ledger rules and rejects one over the limit
// with that single failure. LedgerState implements it; validators that do not
// implement it skip the early check and rely on the ledger's own rule.
type TxExUnitsLimitChecker interface {
	// CheckTxExUnits returns the ledger's ExUnitsTooBigUTxO error for tx of
	// era txType, or nil. It must return nil whenever the ledger rule would
	// not reject tx, so the early check never refuses what the ledger
	// accepts.
	CheckTxExUnits(txType uint, tx gledger.Transaction) error
}

// TxRefScriptsSizeLimitProvider optionally reports the ledger's
// per-transaction reference-script limit (MaxRefScriptSizePerTx). The
// reference mempool measures a transaction's non-distinct reference-script
// bytes before applying the ledger rules and rejects one over the limit with
// that single failure. LedgerState implements it; validators that do not
// implement it skip the early check and rely on the ledger's own rule.
type TxRefScriptsSizeLimitProvider interface {
	// MaxRefScriptSizePerTx returns the limit the ledger applies to a
	// transaction of era txType, and whether it is known. It must report
	// false rather than a smaller limit than the ledger would apply.
	MaxRefScriptSizePerTx(txType uint) (uint64, bool)
}

type MempoolConfig struct {
	PromRegistry    prometheus.Registerer
	Validator       TxValidator
	Logger          *slog.Logger
	EventBus        *event.EventBus
	MempoolCapacity int64
	// CapacityFunc, when set, returns the capacity in bytes currently in
	// force. MempoolCapacity is the capacity until the first call, and the
	// one kept whenever the function reports zero or less. The function is
	// called without any pool lock held, as often as admission, chain updates
	// and the cleanup interval need a fresh value, so it must be cheap once
	// warm. Calls never overlap: while one is in progress, other callers use
	// the capacity last returned. Only admission follows it: MempoolCapacity stays the bound on the
	// bodies relay consumers retain and the base of their derived cache
	// budget, because transactions admitted under a larger capacity remain.
	CapacityFunc         func() int64
	TransactionTTL       time.Duration
	CleanupInterval      time.Duration
	EvictionWatermark    float64
	RejectionWatermark   float64
	RevalidationDeltaCap int
	// ConsumerCacheSize bounds the number of transaction bodies retained per
	// transaction-submission consumer. Zero uses DefaultConsumerCacheSize.
	ConsumerCacheSize int
	// ConsumerCacheBytes bounds retained transaction body bytes per consumer.
	// Zero uses one quarter of MempoolCapacity.
	ConsumerCacheBytes int64
	// CurrentSlotFunc returns the current slot, the slot RemoveTxsByHash
	// takes a confirming block to be at. Validity intervals are left to the
	// validator, which judges them at the slot after its applied tip.
	CurrentSlotFunc func() uint64
	// MaxAPISubmissions sizes the validation-slot pool reserved for
	// transactions submitted through an API (see WithAPISubmission). It is
	// separate from the pool used by peer relay, so API load never takes
	// capacity from relay. A submission that waits for a moving ledger keeps
	// its slot. Zero uses the size of the peer pool.
	MaxAPISubmissions int
	// Selection is the order BlockCandidates offers transactions to block
	// production. Empty means SelectionAdmission.
	Selection SelectionPolicy
}

type Mempool struct {
	confirmedMu sync.Mutex
	// pendingConfirmed maps each transaction an added block confirmed to the
	// slot of that block.
	pendingConfirmed map[string]uint64
	// pendingUnsettled holds the transactions of rolled-back blocks whose
	// settled outputs must leave the overlay; see settledTx.
	pendingUnsettled map[string]struct{}
	// Rolled-back bodies are held only until a successful chain rebuild.
	pendingRolledBack      map[string]MempoolTransaction
	pendingRolledBackOrder []string
	metrics                struct {
		txsProcessedNum prometheus.Counter
		txsInMempool    prometheus.Gauge
		mempoolBytes    prometheus.Gauge
		txsEvicted      prometheus.Counter
		txsExpired      prometheus.Counter
		implementation  prometheus.Gauge
		// consumerCacheBytesSkipped counts transaction bodies permanently
		// skipped by a consumer's relay cursor for exceeding its per-consumer
		// byte budget. A nonzero rate means relay to that consumer has gone
		// silent for those transactions with no other visible symptom.
		consumerCacheBytesSkipped prometheus.Counter
	}
	validator              TxValidator
	implementation         Implementation
	logger                 *slog.Logger
	eventBus               *event.EventBus
	consumers              map[ouroboros.ConnectionId]*MempoolConsumer
	done                   chan struct{}
	config                 MempoolConfig
	transactions           []*MempoolTransaction
	txByHash               map[string]*MempoolTransaction // O(1) lookup by hash
	currentSizeBytes       int64                          // Cached total size of all transactions in bytes
	transactionCborBytes   int64
	observationID          uint64
	observationSeq         uint64
	addresses              addressIndex
	nextSeq                uint64
	transactionTTL         time.Duration
	cleanupInterval        time.Duration
	evictionWatermark      float64
	rejectionWatermark     float64
	revalidationDeltaCap   int
	revalidationJournalCap int
	stopped                bool
	// capacity is the capacity in force, in bytes. It is only ever written by
	// refreshCapacity, under capacityMu, so the paths that hold the pool lock
	// read it without calling CapacityFunc.
	capacity   atomic.Int64
	capacityMu sync.Mutex
	sync.RWMutex
	doneOnce      sync.Once
	mutationMutex sync.Mutex
	startOnce     sync.Once
	stopOnce      sync.Once
	// stopTimeoutErr records the ctx.Err() from the first Stop call's context
	// if it fired before workerWG drained. stopOnce.Do only executes its
	// closure on the first Stop call, so a local variable set inside that
	// closure would be invisible to any later, concurrent, or repeated Stop
	// call -- this needs to be a field so every caller of Stop (regardless of
	// which one actually ran the closure) can observe the real outcome
	// instead of always getting nil, and so it reflects the context that
	// actually timed out rather than whichever caller happens to check it.
	stopTimeoutErr atomic.Pointer[error]

	workerCancel      context.CancelFunc
	workerWG          sync.WaitGroup
	consumersMutex    sync.Mutex
	relayCacheMutex   sync.Mutex
	relayCacheBytes   int64
	relayCacheChanged chan struct{}
	overlay           *utxoOverlay
	dag               *transactionDAG
	headroomChanged   chan struct{}
	submissionSlots   chan struct{}
	// apiSubmissionSlots is the validation-slot pool for API submissions,
	// kept apart from submissionSlots so API load cannot delay peer relay.
	apiSubmissionSlots chan struct{}

	// rebuildMutex permits one double-buffer rebuild at a time. mutationSeq and
	// mutationJournal are protected by mutationMutex and let that rebuild catch
	// up with admissions/removals performed while ledger validation runs.
	rebuildMutex    sync.Mutex
	mutationSeq     uint64
	mutationJournal []mempoolMutation
	journalActive   bool
	journalOverflow bool

	// syncedTip is the applied tip the pool was last judged against,
	// reportedTip the snapshot tip that judgement left readers, and
	// chainTarget the point of the latest chain update. held is the snapshot
	// reported while a chain update's confirmations wait for the ledger. All
	// are guarded by the pool lock; see snapshot.go.
	syncedTip       ochainsync.Tip
	haveSyncedTip   bool
	reportedTip     ochainsync.Tip
	haveReportedTip bool
	chainTarget     ocommon.Point
	haveChainTarget bool
	held            *heldSnapshot
	snapshotMu      sync.Mutex
	snapshotChanged chan struct{}
}

type mempoolMutation struct {
	seq     uint64
	added   *appliedTx
	addedTx *MempoolTransaction
	removed map[string]struct{}
	// settled and unsettled replay a change to the overlay's settled
	// transactions: unsettled leave it, then settled join it.
	settled   []settledTx
	unsettled map[string]struct{}
	stopped   bool
}

// rebuildStart is what a revalidation reads from the pool, under
// mutationMutex and the pool read lock, before its validation session opens.
type rebuildStart struct {
	// unsettled holds the settled transactions the applied tip no longer
	// covers. When it is non-empty the read stopped there: the other fields
	// are unset and the mutation journal is not open.
	unsettled map[string]struct{}

	// base is a copy of the overlay's applied transactions to revalidate.
	base []appliedTx

	// settled is a copy of the overlay's settled transactions.
	settled []settledTx

	// baseTxs maps each pooled transaction's hash to its entry at the read.
	baseTxs map[string]*MempoolTransaction

	// startSeq is the mutation sequence number at the read, from which the
	// journal replays the mutations the rebuild must catch up on.
	startSeq uint64
}

// listing is a prefix of the pool read under the pool read lock.
type listing[T any] struct {
	// items is the prefix, in the same order as Transactions.
	items []T

	// total is the number of transactions in the pool at the read.
	total int

	// dagErr is why the read fell back to admission order, or nil.
	dagErr error
}

// capacityChange is a capacity read from CapacityFunc and stored.
type capacityChange struct {
	// previous is the capacity in force before the read, in bytes.
	previous int64

	// next is the capacity read and now in force, in bytes.
	next int64
}

// catchupWindow is what a rebuild's catch-up round reads under
// mutationMutex: the mutations recorded since the round's start, or, when
// there are none, the live pool order to commit against.
type catchupWindow struct {
	// delta is up to the round's cap of mutations recorded after the
	// sequence number the round started from.
	delta []mempoolMutation

	// pending is how many mutations were recorded after that sequence
	// number, delta's cap notwithstanding.
	pending int

	// liveOrder is a copy of the pool's admission order and liveSeq the
	// mutation sequence number at the read, both set only when pending is 0.
	liveOrder []*MempoolTransaction
	liveSeq   uint64
}

// rebuildCommit is what a rebuild installs once its candidate is current.
type rebuildCommit struct {
	// candidate is the revalidated pool to install.
	candidate *revalidationCandidate

	// liveSeq is the mutation sequence number the candidate was caught up
	// to; the commit runs only if no mutation landed since.
	liveSeq uint64

	// prefixValid[n] is the number of candidate transactions among the
	// first n of the live order, for translating each consumer's cursor.
	prefixValid []int

	// invalidHashes are the transactions the candidate drops, newest first,
	// and removalKinds why each was dropped.
	invalidHashes []string
	removalKinds  revalidationRemovals

	// observations collects the commit's mutation observations.
	observations *[]mutationObservation
}

// rebuildCommitted is the outcome of a rebuild's commit.
type rebuildCommitted struct {
	// committed says the candidate was installed. It is false when a
	// mutation landed after the catch-up read, and the round runs again.
	committed bool

	// events are the removal events to publish after the locks are
	// released.
	events []event.Event
}

// admissionRead is what an admission reads from the pool under the pool
// lock, before its ledger validation runs without it.
type admissionRead struct {
	// duplicate is set when the pool already holds the transaction, whose
	// last-seen time the read refreshed. The other fields are then unset.
	duplicate bool

	// seen is the overlay the validation runs against, for the later
	// check that no rebuild replaced it.
	seen *utxoOverlay

	// consumed, created and accounts are the pending state the transaction
	// is validated against: the overlay's, less any transactions the
	// admission evicts first.
	consumed map[utxoref.Key]struct{}
	created  map[utxoref.Key]lcommon.Utxo
	accounts *utxoref.StateOverlay

	// needsEviction says the commit evicts from the front of the pool down
	// to targetBytes, in bytes, to make room.
	needsEviction bool
	targetBytes   int64

	// outputBytes is the size of the transaction's produced outputs, and
	// txSize its whole size in the pool, both in bytes.
	outputBytes int64
	txSize      int64
}

type revalidationCandidate struct {
	overlay      *utxoOverlay
	transactions []*MempoolTransaction
	txByHash     map[string]*MempoolTransaction
	sizeBytes    int64
	cborBytes    int64
	// Each entry holds why the transaction was rejected; the drop is logged only
	// once the commit that removes it succeeds.
	invalid map[string]error
}

func newRevalidationCandidate() *revalidationCandidate {
	return &revalidationCandidate{
		overlay:  newUtxoOverlay(),
		txByHash: make(map[string]*MempoolTransaction),
		invalid:  make(map[string]error),
	}
}

// newSettledRevalidationCandidate returns a candidate whose overlay starts
// with the live overlay's settled transactions, so revalidation resolves the
// outputs of transactions a block confirmed before the ledger applied it.
func newSettledRevalidationCandidate(
	settled []settledTx,
) *revalidationCandidate {
	c := newRevalidationCandidate()
	if len(settled) > 0 {
		c.overlay.updateSettled(nil, settled, nil)
	}
	return c
}

// reject records a transaction that failed revalidation. Its outputs leave
// the candidate overlay, but its descendants are still validated: a parent
// fails because a block confirmed it as readily as because it became invalid,
// and only the ledger can tell which, by holding the parent's outputs or not.
func (c *revalidationCandidate) reject(
	at appliedTx,
	tx *MempoolTransaction,
	validationErr error,
) {
	if tx != nil {
		c.invalid[at.hash] = validationErr
	}
}

// removeAndSettle replays a recorded removal together with its change to the
// settled transactions.
func (c *revalidationCandidate) removeAndSettle(
	hashes map[string]struct{},
	settled []settledTx,
	unsettled map[string]struct{},
) {
	if len(hashes) == 0 && len(settled) == 0 && len(unsettled) == 0 {
		return
	}
	c.overlay.updateSettled(hashes, settled, unsettled)
	if len(hashes) == 0 {
		return
	}
	remaining := make([]*MempoolTransaction, 0, len(c.transactions))
	for _, tx := range c.transactions {
		if _, remove := hashes[tx.Hash]; remove {
			delete(c.txByHash, tx.Hash)
			delete(c.invalid, tx.Hash)
			c.sizeBytes -= tx.retainedBytes()
			c.cborBytes -= int64(len(tx.Cbor))
			continue
		}
		remaining = append(remaining, tx)
	}
	c.transactions = remaining
	for hash := range hashes {
		delete(c.invalid, hash)
	}
}

func (c *revalidationCandidate) add(
	at appliedTx,
	tx *MempoolTransaction,
	decoded gledger.Transaction,
) {
	c.overlay.applyTx(at.hash, at.txType, decoded, tx.Cbor)
	c.transactions = append(c.transactions, tx)
	c.txByHash[at.hash] = tx
	c.sizeBytes += tx.retainedBytes()
	c.cborBytes += int64(len(tx.Cbor))
	delete(c.invalid, at.hash)
}

// appliedTx records a pending transaction and its UTxO effects for overlay
// rebuild. It holds no copy of the transaction bytes; currentSizeBytes counts
// the pool entry's Cbor and the decoded outputs in created.
type appliedTx struct {
	hash     string
	txType   uint
	consumed []utxoref.Key                // UTxO keys consumed by this TX
	created  map[utxoref.Key]lcommon.Utxo // UTxO keys created by this TX
	// stateCbor is the pool entry's own CBOR slice, shared and not copied,
	// kept only when the transaction changes ledger state beyond UTxOs so the
	// state overlay can be rebuilt from survivors. Its bytes are the ones
	// currentSizeBytes already counts.
	stateCbor []byte
	stateType uint
}

func cloneAppliedTx(at appliedTx) appliedTx {
	ret := at
	ret.consumed = slices.Clone(at.consumed)
	ret.created = maps.Clone(at.created)
	return ret
}

// newAppliedTx reads a validated transaction's overlay effects without
// changing any overlay, and reports whether it has reward-account effects.
// cbor must be the pool entry's retained CBOR; the record shares it rather
// than copying.
func newAppliedTx(
	hash string,
	txType uint,
	tx lcommon.Transaction,
	cbor []byte,
) (appliedTx, bool) {
	changesState := utxoref.ChangesState(tx)

	// Consumed is the consensus spent set: regular inputs for valid
	// transactions and collateral for phase-2-invalid transactions. Using
	// Inputs here would incorrectly reserve an input the ledger does not spend.
	inputs := tx.Consumed()
	consumed := make([]utxoref.Key, 0, len(inputs))
	for _, input := range inputs {
		consumed = append(consumed, utxoref.ForInput(input))
	}

	created := make(map[utxoref.Key]lcommon.Utxo)
	for _, utxo := range tx.Produced() {
		created[utxoref.ForUtxo(utxo)] = utxo
	}

	// If the transaction changes ledger state beyond UTxOs, then its CBOR is
	// kept, so that the state overlay can be rebuilt from survivors.
	var (
		stateCbor []byte
		stateType uint
	)
	if changesState {
		stateCbor = cbor
		stateType = txType
	}

	return appliedTx{
		hash:      hash,
		txType:    txType,
		consumed:  consumed,
		created:   created,
		stateCbor: stateCbor,
		stateType: stateType,
	}, changesState
}

// recordMutationLocked appends an ordered mutation for an active rebuild.
// The caller must hold mutationMutex and must invoke this only after the live
// pool and overlay mutation has committed.
func (m *Mempool) recordMutationLocked(mutation mempoolMutation) {
	m.mutationSeq++
	mutation.seq = m.mutationSeq
	if m.journalActive {
		if len(m.mutationJournal) >= m.revalidationJournalCap {
			m.journalOverflow = true
			return
		}
		m.mutationJournal = append(m.mutationJournal, mutation)
	}
}

// settledTx is a pool transaction a block confirmed, kept in the overlay
// after it leaves the pool until the ledger has applied that block.
//
// The chain store announces a block before the ledger applies it. Until it
// does, the outputs of the transactions the block confirmed are neither in
// the pool nor in the ledger, and descendants spending them would be judged
// invalid. A settled transaction keeps those outputs resolvable and its
// inputs spent. Only UTxO effects are kept: the transaction's CBOR and its
// reward-account effects are not.
type settledTx struct {
	at appliedTx
	// slot is the slot of the confirming block. The ledger has applied the
	// block once its tip reaches slot.
	slot  uint64
	since time.Time
	// bytes is what the transaction was charged in the pool.
	bytes int64
}

// settledRetention bounds how long a settled transaction is kept when the
// ledger does not reach its block, as on a rollback the mempool missed.
const settledRetention = 2 * time.Minute

// utxoOverlay tracks cumulative UTxO state changes from all pending mempool TXs.
type utxoOverlay struct {
	consumed map[utxoref.Key]struct{}     // all inputs consumed by pending TXs
	created  map[utxoref.Key]lcommon.Utxo // all outputs created by pending TXs
	accounts *utxoref.StateOverlay        // reward-account effects of pending TXs
	applied  []appliedTx                  // ordered list for rebuild
	// settled holds confirmed transactions, oldest first, whose block the
	// ledger has not yet applied. Their UTxO effects precede applied's in
	// consumed and created.
	settled      []settledTx
	settledBytes int64
}

func newUtxoOverlay() *utxoOverlay {
	return &utxoOverlay{
		consumed: make(map[utxoref.Key]struct{}),
		created:  make(map[utxoref.Key]lcommon.Utxo),
		accounts: utxoref.NewStateOverlay(),
	}
}

// applyTx adds a validated transaction's effects to the overlay. cbor must be
// the pool entry's retained CBOR; the overlay shares it rather than copying.
func (o *utxoOverlay) applyTx(
	hash string,
	txType uint,
	tx lcommon.Transaction,
	cbor []byte,
) {
	o.addApplied(newAppliedTx(hash, txType, tx, cbor))
}

// addApplied adds effects that newAppliedTx read to the overlay. It reads
// nothing from the transaction, so that a commit which reads the effects
// first cannot panic part-way through its writes on a malformed transaction.
func (o *utxoOverlay) addApplied(at appliedTx, changesState bool) {
	if changesState {
		o.accounts.ApplyEncoded(at.txType, at.stateCbor)
	}

	for _, key := range at.consumed {
		o.consumed[key] = struct{}{}
	}

	maps.Copy(o.created, at.created)
	o.applied = append(o.applied, at)
}

// reset clears the overlay to empty state.
func (o *utxoOverlay) reset() {
	o.consumed = make(map[utxoref.Key]struct{})
	o.created = make(map[utxoref.Key]lcommon.Utxo)
	o.accounts = utxoref.NewStateOverlay()
	o.applied = nil
	o.settled = nil
	o.settledBytes = 0
}

// rebuildAggregates rebuilds consumed/created maps from the applied list.
func (o *utxoOverlay) rebuildAggregates() {
	o.consumed, o.created, o.accounts = aggregateApplied(
		o.settled, o.applied, o.accounts,
	)
}

// updateSettled removes the hashes from applied, then removes the unsettled
// hashes from settled and appends settled, replacing any entry of the same
// hash. The caller computes settled from the live overlay so that replaying
// the same change on a revalidation candidate leaves it with the same
// settled transactions.
func (o *utxoOverlay) updateSettled(
	remove map[string]struct{},
	settled []settledTx,
	unsettled map[string]struct{},
) {
	if len(remove) > 0 {
		remaining := make([]appliedTx, 0, len(o.applied))
		for _, at := range o.applied {
			if _, ok := remove[at.hash]; !ok {
				remaining = append(remaining, at)
			}
		}
		o.applied = remaining
	}
	if len(settled) > 0 || len(unsettled) > 0 {
		replaced := make(map[string]struct{}, len(settled))
		for _, st := range settled {
			replaced[st.at.hash] = struct{}{}
		}
		kept := make([]settledTx, 0, len(o.settled)+len(settled))
		o.settledBytes = 0
		for _, st := range o.settled {
			if _, ok := unsettled[st.at.hash]; ok {
				continue
			}
			if _, ok := replaced[st.at.hash]; ok {
				continue
			}
			kept = append(kept, st)
			o.settledBytes += st.bytes
		}
		for _, st := range settled {
			kept = append(kept, st)
			o.settledBytes += st.bytes
		}
		o.settled = kept
	}
	o.rebuildAggregates()
}

// releasesSettledUnderPool reports whether release names a transaction the
// overlay holds, settled or applied, while a transaction in applied, other
// than those in skip, remains. A released applied transaction is one confirmed
// ahead of the applied tip that the settled budget could not keep, so its
// outputs leave the overlay with it. A remaining transaction may resolve a
// released output as a spent input, a reference input or collateral, and
// appliedTx records only the spent inputs, so any such release is treated as
// orphaning it.
func (o *utxoOverlay) releasesSettledUnderPool(
	release map[string]struct{},
	skip map[string]struct{},
) bool {
	if len(release) == 0 {
		return false
	}
	pooled := false
	for _, at := range o.applied {
		if _, ok := skip[at.hash]; !ok {
			pooled = true
			break
		}
	}
	if !pooled {
		return false
	}
	for _, st := range o.settled {
		if _, ok := release[st.at.hash]; ok {
			return true
		}
	}
	for _, at := range o.applied {
		if _, ok := release[at.hash]; ok {
			return true
		}
	}
	return false
}

// settledChange computes the change to settled that confirming the pool
// transactions in slots makes, and that releasing the settled transactions
// that are no longer needed makes: those in unsettle, those whose block the
// ledger has applied (slot at or below tipSlot), those older than
// settledRetention, and the oldest beyond budget bytes. A pool transaction is
// settled only when its block is ahead of tipSlot. The returned unsettled
// includes unsettle, and the pool transactions confirmed ahead of tipSlot
// that the budget leaves unsettled: their outputs leave the overlay before
// the ledger holds them.
func (o *utxoOverlay) settledChange(
	slots map[string]uint64,
	sizes map[string]int64,
	unsettle map[string]struct{},
	tipSlot uint64,
	now time.Time,
	budget int64,
) ([]settledTx, map[string]struct{}) {
	unsettled := make(map[string]struct{}, len(unsettle))
	maps.Copy(unsettled, unsettle)
	var settled []settledTx
	for _, at := range o.applied {
		slot, ok := slots[at.hash]
		if !ok || slot <= tipSlot {
			continue
		}
		st := settledTx{
			at:    cloneAppliedTx(at),
			slot:  slot,
			since: now,
			bytes: sizes[at.hash],
		}
		// The ledger, not the overlay, holds a confirmed transaction's
		// reward-account effects once it applies the block.
		st.at.stateCbor = nil
		settled = append(settled, st)
		// A transaction the pool settles anew replaces its old entry.
		delete(unsettled, at.hash)
	}
	var total int64
	var keep []settledTx
	for _, st := range o.settled {
		_, released := unsettled[st.at.hash]
		if released || st.slot <= tipSlot ||
			now.Sub(st.since) > settledRetention {
			unsettled[st.at.hash] = struct{}{}
			continue
		}
		keep = append(keep, st)
		total += st.bytes
	}
	for _, st := range settled {
		total += st.bytes
	}
	// Over budget, release the oldest first.
	for _, st := range keep {
		if total <= budget {
			break
		}
		unsettled[st.at.hash] = struct{}{}
		total -= st.bytes
	}
	for len(settled) > 0 && total > budget {
		unsettled[settled[0].at.hash] = struct{}{}
		total -= settled[0].bytes
		settled = settled[1:]
	}
	for _, st := range settled {
		delete(unsettled, st.at.hash)
	}
	return settled, unsettled
}

// aggregateApplied folds the settled transactions' UTxO effects, then ordered
// applied transactions, into the overlay maps. applied must be a subsequence
// of the transactions previous was built from. When none of the dropped
// transactions changed ledger state, previous is still the right state overlay
// and is reused with everything it has folded. A rebuilt overlay keeps
// previous's base generation.
func aggregateApplied(
	settled []settledTx,
	applied []appliedTx,
	previous *utxoref.StateOverlay,
) (
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) {
	consumed := make(map[utxoref.Key]struct{})
	created := make(map[utxoref.Key]lcommon.Utxo)
	for _, st := range settled {
		for _, key := range st.at.consumed {
			consumed[key] = struct{}{}
		}
		maps.Copy(created, st.at.created)
	}
	accounts := previous.Empty()
	stateful := 0
	for _, at := range applied {
		for _, key := range at.consumed {
			consumed[key] = struct{}{}
		}
		maps.Copy(created, at.created)
		if at.stateCbor != nil {
			stateful++
			accounts.ApplyEncoded(at.stateType, at.stateCbor)
		}
	}
	if previous != nil && previous.Len() == stateful {
		accounts = previous
	}
	return consumed, created, accounts
}

// removeByHashes removes the specified TXs from the overlay without cascading
// to their descendants. Use for confirmed TXs whose outputs now exist in the
// confirmed ledger state, making any chained descendants still valid.
func (o *utxoOverlay) removeByHashes(hashes map[string]struct{}) {
	remaining := make([]appliedTx, 0, len(o.applied))
	for _, at := range o.applied {
		if _, remove := hashes[at.hash]; !remove {
			remaining = append(remaining, at)
		}
	}
	o.applied = remaining
	o.rebuildAggregates()
}

// removeBatchWithDescendants removes the specified TXs from the applied list,
// then iteratively prunes any descendant TXs that consume UTxOs created by
// removed TXs. Calls rebuildAggregates before returning.
// Returns the hashes of pruned descendants (not including the primary hashes).
func (o *utxoOverlay) removeBatchWithDescendants(
	hashes map[string]struct{},
) []string {
	// Remove specified TXs and collect their created UTxOs
	orphanedUtxos := make(map[utxoref.Key]struct{})
	var remaining []appliedTx
	for _, at := range o.applied {
		if _, remove := hashes[at.hash]; remove {
			for key := range at.created {
				orphanedUtxos[key] = struct{}{}
			}
		} else {
			remaining = append(remaining, at)
		}
	}
	o.applied = remaining

	// Iteratively prune TXs that consume orphaned UTxOs (transitive)
	var pruned []string
	if len(orphanedUtxos) > 0 {
		changed := true
		for changed {
			changed = false
			var newRemaining []appliedTx
			for _, at := range o.applied {
				isOrphan := false
				for _, key := range at.consumed {
					if _, ok := orphanedUtxos[key]; ok {
						isOrphan = true
						break
					}
				}
				if isOrphan {
					for key := range at.created {
						orphanedUtxos[key] = struct{}{}
					}
					pruned = append(pruned, at.hash)
					changed = true
				} else {
					newRemaining = append(newRemaining, at)
				}
			}
			o.applied = newRemaining
		}
	}

	o.rebuildAggregates()
	return pruned
}

// simulateRemoveBatch computes what consumed/created maps would look like
// after removing the specified TXs and their descendants, without mutating
// the overlay. Used to validate incoming TXs before committing eviction.
func (o *utxoOverlay) simulateRemoveBatch(
	hashes map[string]struct{},
) (
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) {
	// Remove specified TXs and collect their created UTxOs
	orphanedUtxos := make(map[utxoref.Key]struct{})
	remaining := make([]appliedTx, 0, len(o.applied))
	for _, at := range o.applied {
		if _, remove := hashes[at.hash]; remove {
			for key := range at.created {
				orphanedUtxos[key] = struct{}{}
			}
		} else {
			remaining = append(remaining, at)
		}
	}
	// Iteratively prune TXs that consume orphaned UTxOs (transitive)
	if len(orphanedUtxos) > 0 {
		changed := true
		for changed {
			changed = false
			var newRemaining []appliedTx
			for _, at := range remaining {
				isOrphan := false
				for _, key := range at.consumed {
					if _, ok := orphanedUtxos[key]; ok {
						isOrphan = true
						break
					}
				}
				if isOrphan {
					for key := range at.created {
						orphanedUtxos[key] = struct{}{}
					}
					changed = true
				} else {
					newRemaining = append(newRemaining, at)
				}
			}
			remaining = newRemaining
		}
	}
	return aggregateApplied(o.settled, remaining, o.accounts)
}

// ErrAppliedLookup reports that a peer-submitted transaction failed
// validation and the storage read that tells whether the ledger already
// applied it also failed, so no verdict was reached on the transaction.
var ErrAppliedLookup = errors.New("mempool: applied transaction lookup failed")

// ErrNilValidator is returned by runtime mempool operations that require
// a non-nil validator. The constructor refuses to build a Mempool without
// one, so seeing this in a running node is a programmer error — but
// returning it lets the chain-update loop log and continue rather than
// crash the node.
var ErrNilValidator = errors.New("mempool: validator is nil")

// ErrMempoolStopped is returned when admission is attempted after shutdown.
var ErrMempoolStopped = errors.New("mempool: stopped")

// ErrTransactionAlreadyApplied reports that ledger validation rejected a
// transaction whose hash is already applied in the same ledger snapshot.
var ErrTransactionAlreadyApplied = errors.New(
	"mempool: transaction already applied",
)

type apiSubmissionKey struct{}

type peerSubmissionKey struct{}

// WithAPISubmission marks ctx as belonging to a transaction submitted through
// an API. AddTransaction validates such a transaction in the API slot pool
// instead of the pool shared by peer relay and local submission. An API
// client names no era, so AddTransaction judges bytes that were read as of a
// later era than the ledger's in the ledger's era, when they belong to it.
func WithAPISubmission(ctx context.Context) context.Context {
	return context.WithValue(ctx, apiSubmissionKey{}, struct{}{})
}

func isAPISubmission(ctx context.Context) bool {
	_, ok := ctx.Value(apiSubmissionKey{}).(struct{})
	return ok
}

type clientSubmissionKey struct{}

// WithClientSubmission marks ctx as belonging to a transaction a
// node-to-client LocalTxSubmission client submitted. Like an API submission,
// it waits for room in a full pool rather than being refused, until ctx ends.
func WithClientSubmission(ctx context.Context) context.Context {
	return context.WithValue(ctx, clientSubmissionKey{}, struct{}{})
}

// waitsForRoom reports whether a submission waits for room in a full pool, as
// cardano-node holds a client's submission until a block frees room. Peer
// relay waits for headroom itself before it requests the body.
func waitsForRoom(ctx context.Context) bool {
	_, client := ctx.Value(clientSubmissionKey{}).(struct{})
	return client || isAPISubmission(ctx)
}

// WithPeerSubmission marks ctx as belonging to a transaction relayed by a
// peer. Admission uses the marker only to classify a ledger rejection for a
// transaction already applied in the validation snapshot.
func WithPeerSubmission(ctx context.Context) context.Context {
	return context.WithValue(ctx, peerSubmissionKey{}, struct{}{})
}

func isPeerSubmission(ctx context.Context) bool {
	_, ok := ctx.Value(peerSubmissionKey{}).(struct{})
	return ok
}

type submissionCapacityProvider interface {
	MempoolSubmissionCapacity() int
}

// MempoolFullError reports an admission refused for capacity. CurrentSize and
// TxSize are in the units capacity is charged in: a transaction's CBOR plus
// the CBOR of the decoded outputs the pool keeps for it.
type MempoolFullError struct {
	CurrentSize int
	TxSize      int
	Capacity    int64
}

func (e *MempoolFullError) Error() string {
	return fmt.Sprintf(
		"mempool full: current size=%d bytes, tx size=%d bytes, capacity=%d bytes",
		e.CurrentSize,
		e.TxSize,
		e.Capacity,
	)
}

func newMempool(
	config MempoolConfig,
	implementation Implementation,
) (*Mempool, error) {
	if config.Validator == nil {
		return nil, ErrNilValidator
	}
	submissionCapacity := DefaultMaxConcurrentSubmissions
	if provider, ok := config.Validator.(submissionCapacityProvider); ok {
		if limit := provider.MempoolSubmissionCapacity(); limit > 0 {
			submissionCapacity = min(submissionCapacity, limit)
		}
	}
	apiSubmissionCapacity := config.MaxAPISubmissions
	if apiSubmissionCapacity < 0 {
		return nil, fmt.Errorf(
			"invalid API submission capacity: %d (must not be negative)",
			apiSubmissionCapacity,
		)
	}
	if apiSubmissionCapacity == 0 {
		apiSubmissionCapacity = submissionCapacity
	}
	if !implementation.Valid() {
		return nil, fmt.Errorf(
			"unknown mempool implementation %q",
			implementation,
		)
	}
	if !config.Selection.Valid() {
		return nil, fmt.Errorf(
			"unknown mempool selection policy %q",
			config.Selection,
		)
	}
	evictionWatermark := config.EvictionWatermark
	if evictionWatermark < 0 {
		return nil, fmt.Errorf(
			"invalid eviction watermark: %f (must be in range [0, 1))",
			evictionWatermark,
		)
	}
	if evictionWatermark == 0 {
		evictionWatermark = DefaultEvictionWatermark
	}
	rejectionWatermark := config.RejectionWatermark
	if rejectionWatermark == 0 {
		rejectionWatermark = DefaultRejectionWatermark
	}
	if rejectionWatermark <= 0 || rejectionWatermark > 1 {
		return nil, fmt.Errorf(
			"invalid rejection watermark: %f (must be in range (0, 1])",
			rejectionWatermark,
		)
	}
	if evictionWatermark > 0 && evictionWatermark >= rejectionWatermark {
		return nil, fmt.Errorf(
			"eviction watermark (%f) must be less than rejection watermark (%f)",
			evictionWatermark,
			rejectionWatermark,
		)
	}
	transactionTTL := config.TransactionTTL
	if transactionTTL == 0 {
		transactionTTL = DefaultTransactionTTL
	}
	cleanupInterval := config.CleanupInterval
	if cleanupInterval <= 0 {
		cleanupInterval = DefaultCleanupInterval
	}
	revalidationDeltaCap := config.RevalidationDeltaCap
	if revalidationDeltaCap <= 0 {
		revalidationDeltaCap = DefaultRevalidationDeltaCap
	}
	m := &Mempool{
		eventBus: config.EventBus,
		consumers: make(
			map[ouroboros.ConnectionId]*MempoolConsumer,
		),
		txByHash:               make(map[string]*MempoolTransaction),
		addresses:              newAddressIndex(),
		overlay:                newUtxoOverlay(),
		validator:              config.Validator,
		implementation:         implementation,
		config:                 config,
		done:                   make(chan struct{}),
		relayCacheChanged:      make(chan struct{}),
		transactionTTL:         transactionTTL,
		cleanupInterval:        cleanupInterval,
		evictionWatermark:      evictionWatermark,
		rejectionWatermark:     rejectionWatermark,
		revalidationDeltaCap:   revalidationDeltaCap,
		revalidationJournalCap: defaultRevalidationJournalCap,
		submissionSlots: make(
			chan struct{},
			submissionCapacity,
		),
		apiSubmissionSlots: make(
			chan struct{},
			apiSubmissionCapacity,
		),
	}
	if implementation == ImplementationDAG {
		m.dag = newTransactionDAG()
	}
	m.headroomChanged = make(chan struct{})
	m.capacity.Store(config.MempoolCapacity)
	if config.Logger == nil {
		// Create logger to throw away logs
		// We do this so we don't have to add guards around every log operation
		m.logger = slog.New(
			slog.NewJSONHandler(io.Discard, nil),
		)
	} else {
		m.logger = config.Logger
	}
	if config.MempoolCapacity <= 0 {
		m.logger.Warn(
			"mempool capacity is zero or negative; "+
				"all transactions will be rejected",
			"component", "mempool",
			"capacity", config.MempoolCapacity,
		)
	}
	// Init metrics before launching goroutines that reference them
	promautoFactory := promauto.With(config.PromRegistry)
	m.metrics.txsProcessedNum = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_txsProcessedNum_int",
			Help: "total transactions processed",
		},
	)
	m.metrics.txsInMempool = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_txsInMempool_int",
			Help: "current count of mempool transactions",
		},
	)
	m.metrics.mempoolBytes = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_mempoolBytes_int",
			Help: "current size of mempool transactions in bytes",
		},
	)
	m.metrics.txsEvicted = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_metrics_txsEvictedNum_int",
			Help: "total transactions evicted from mempool",
		},
	)
	m.metrics.txsExpired = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_metrics_txsExpiredNum_int",
			Help: "total transactions expired from mempool by TTL",
		},
	)
	m.metrics.consumerCacheBytesSkipped = promautoFactory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_metrics_consumerCacheBytesSkippedNum_int",
			Help: "total tx bodies skipped for exceeding a consumer's byte budget",
		},
	)
	m.metrics.implementation = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: "dingo_metrics_mempool_info",
			Help: "mempool implementation identity",
			ConstLabels: prometheus.Labels{
				"implementation": string(implementation),
			},
		},
	)
	m.metrics.implementation.Set(1)
	promautoFactory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "dingo_mempool_capacity_bytes",
			Help: "mempool capacity in force in bytes",
		},
		func() float64 { return float64(m.capacity.Load()) },
	)
	return m, nil
}

// Start begins the mempool background lifecycle. Construction is deliberately
// side-effect free so the plugin host owns startup and rollback.
func (m *Mempool) Start(ctx context.Context) error {
	// Honor a caller that has already abandoned startup: do not launch the
	// background workers if the context is cancelled.
	if err := ctx.Err(); err != nil {
		return err
	}
	// Settled before the pool takes traffic, so the exported capacity gauge
	// does not report the configured capacity until the first admission.
	m.refreshCapacity()
	m.Lock()
	defer m.Unlock()
	if m.stopped {
		return ErrMempoolStopped
	}
	m.startOnce.Do(func() {
		workerCtx, cancelWorker := context.WithCancel(ctx)
		m.workerCancel = cancelWorker
		var (
			chainUpdateSubId event.EventSubscriberId
			chainUpdateChan  <-chan event.Event
		)
		if m.eventBus != nil {
			// Install the subscription before Start reports readiness so an
			// immediate chain update cannot pass the worker before it listens.
			chainUpdateSubId, chainUpdateChan = m.eventBus.SubscribeWithBuffer(
				chain.ChainUpdateEventType,
				event.EventQueueSize,
			)
		}
		// Recorded before the worker that follows the ledger starts, so a tip
		// the ledger publishes before that worker runs is still a move.
		m.noteEmptyPoolTipLocked()
		published, _ := m.validator.(TxValidationSettledProvider)
		if _, ok := m.validator.(AppliedTipProvider); !ok {
			published = nil
		}
		m.workerWG.Add(3)
		go func() {
			defer m.workerWG.Done()
			m.processChainEvents(workerCtx, chainUpdateSubId, chainUpdateChan)
		}()
		go func() {
			defer m.workerWG.Done()
			m.expireTransactions(workerCtx)
		}()
		go func() {
			defer m.workerWG.Done()
			m.followAppliedTip(workerCtx, published)
		}()
	})
	return nil
}

func (m *Mempool) AddConsumer(connId ouroboros.ConnectionId) *MempoolConsumer {
	m.RLock()
	defer m.RUnlock()
	if m.stopped {
		return nil
	}
	m.consumersMutex.Lock()
	defer m.consumersMutex.Unlock()
	if consumer := m.consumers[connId]; consumer != nil {
		return consumer
	}
	consumer := newConsumer(
		m,
		m.config.ConsumerCacheSize,
		m.config.ConsumerCacheBytes,
	)
	m.consumers[connId] = consumer
	return consumer
}

// NewConsumer exposes AddConsumer through the neutral Service contract.
func (m *Mempool) NewConsumer(connId ouroboros.ConnectionId) Consumer {
	consumer := m.AddConsumer(connId)
	if consumer == nil {
		// AddConsumer returns a nil *MempoolConsumer when the mempool is
		// stopped. Return an untyped nil interface so callers' == nil checks
		// detect it, rather than a non-nil interface wrapping a nil pointer.
		return nil
	}
	return consumer
}

func (m *Mempool) RemoveConsumer(connId ouroboros.ConnectionId) {
	m.consumersMutex.Lock()
	consumer := m.consumers[connId]
	delete(m.consumers, connId)
	m.consumersMutex.Unlock()
	if consumer != nil {
		consumer.cancel()
		consumer.ClearCache()
	}
}

// reserveRelayCacheBytes charges retained transaction bytes across every
// consumer. A consumer also applies this same limit independently, so neither
// one connection nor all connections together can retain more transaction
// body data than the configured mempool capacity.
func (m *Mempool) reserveRelayCacheBytes(size int64) (bool, <-chan struct{}) {
	m.relayCacheMutex.Lock()
	defer m.relayCacheMutex.Unlock()
	if size > m.config.MempoolCapacity-m.relayCacheBytes {
		return false, m.relayCacheChanged
	}
	m.relayCacheBytes += size
	return true, nil
}

func (m *Mempool) releaseRelayCacheBytes(size int64) {
	if size <= 0 {
		return
	}
	m.relayCacheMutex.Lock()
	m.relayCacheBytes -= size
	if m.relayCacheBytes < 0 {
		m.relayCacheBytes = 0
	}
	close(m.relayCacheChanged)
	m.relayCacheChanged = make(chan struct{})
	m.relayCacheMutex.Unlock()
}

func (m *Mempool) Stop(ctx context.Context) error {
	var observations []mutationObservation
	defer func() { emitMutationObservations(ctx, observations) }()
	m.logger.Debug("stopping mempool")
	m.stopOnce.Do(func() {
		m.Lock()
		cancelWorker := m.workerCancel
		m.Unlock()
		if cancelWorker != nil {
			cancelWorker()
		}
		// Establish a terminal state before waiting for background workers.
		// Releasing the mutation and pool locks lets in-flight workers finish.
		m.mutationMutex.Lock()
		m.Lock()
		m.stopped = true
		m.recordMutationLocked(mempoolMutation{stopped: true})
		m.doneOnce.Do(func() { close(m.done) })
		m.notifyHeadroomChangedLocked()
		m.Unlock()
		m.mutationMutex.Unlock()

		// Wait for the background workers to drain, but honor the caller's
		// deadline so a wedged worker cannot block shutdown forever. The
		// terminal state above already rejects new work and signals the
		// workers to exit, so if the context fires first the mempool is still
		// safely stopped; we only skip the best-effort memory teardown below
		// (the workers will still exit on their own once they observe the
		// closed done channel). Stop stays best-effort and returns nil.
		workersDone := make(chan struct{})
		go func() {
			m.workerWG.Wait()
			close(workersDone)
		}()
		select {
		case <-workersDone:
		case <-ctx.Done():
			m.logger.Info(
				"mempool stop cancelled before workers drained; "+
					"skipping teardown",
				"error", ctx.Err(),
			)
			cancelErr := ctx.Err()
			m.stopTimeoutErr.Store(&cancelErr)
			return
		}

		m.mutationMutex.Lock()
		defer m.mutationMutex.Unlock()
		m.Lock()
		defer m.Unlock()
		m.consumersMutex.Lock()
		for _, consumer := range m.consumers {
			if consumer != nil {
				consumer.ClearCache()
			}
		}
		m.consumers = make(map[ouroboros.ConnectionId]*MempoolConsumer)
		m.consumersMutex.Unlock()

		var resetHashes []string
		if tracing.Complete() {
			for _, tx := range m.transactions {
				resetHashes = append(resetHashes, tx.Hash)
			}
		}
		m.transactions = []*MempoolTransaction{}
		m.txByHash = make(map[string]*MempoolTransaction)
		m.addresses = newAddressIndex()
		m.currentSizeBytes = 0
		m.transactionCborBytes = 0
		m.overlay.reset()
		if m.dag != nil {
			m.dag.rebuild(nil)
		}
		m.metrics.txsInMempool.Set(0)
		m.metrics.mempoolBytes.Set(0)
		m.captureMutationLocked("reset", resetHashes, &observations)
	})

	if timeoutErr := m.stopTimeoutErr.Load(); timeoutErr != nil {
		return fmt.Errorf(
			"mempool stop: %w before background workers drained",
			*timeoutErr,
		)
	}

	m.logger.Debug("mempool stopped")
	return nil
}

func (m *Mempool) Consumer(connId ouroboros.ConnectionId) *MempoolConsumer {
	m.consumersMutex.Lock()
	defer m.consumersMutex.Unlock()
	return m.consumers[connId]
}

// FindConsumer exposes Consumer through the neutral Service contract.
func (m *Mempool) FindConsumer(connId ouroboros.ConnectionId) Consumer {
	consumer := m.Consumer(connId)
	if consumer == nil {
		return nil
	}
	return consumer
}

// ProviderConfig is the canonical configuration for built-in mempool
// providers.
type ProviderConfig struct {
	Capacity             int64   `yaml:"capacity"`
	EvictionWatermark    float64 `yaml:"evictionWatermark"`
	RejectionWatermark   float64 `yaml:"rejectionWatermark"`
	RevalidationDeltaCap int     `yaml:"revalidationDeltaCap"`
	// ConsumerCacheBytes bounds retained transaction body bytes per relay
	// consumer. Zero uses one quarter of Capacity; see
	// MempoolConfig.ConsumerCacheBytes.
	ConsumerCacheBytes int64 `yaml:"consumerCacheBytes"`
	// MaxAPISubmissions sizes the validation-slot pool for transactions
	// submitted through an API, separate from the pool used by peer relay.
	// Zero uses the size of the peer pool; see MempoolConfig.MaxAPISubmissions.
	MaxAPISubmissions int `yaml:"maxApiSubmissions"`
	// Selection is "admission" (the default) or "feeDensity"; see
	// MempoolConfig.Selection.
	Selection SelectionPolicy `yaml:"selection"`
}

// ProviderDependencies are runtime dependencies assembled after ledger and
// database startup.
type ProviderDependencies struct {
	PromRegistry    prometheus.Registerer
	Validator       TxValidator
	Logger          *slog.Logger
	EventBus        *event.EventBus
	CurrentSlotFunc func() uint64
	// CapacityFunc supplies MempoolConfig.CapacityFunc.
	CapacityFunc func() int64
}

// RegisterProvider registers the FIFO compatibility alias as mempool/default.
func RegisterProvider(host *plugin.Host) error {
	return registerProvider(host, "default", ImplementationFIFO)
}

// RegisterFIFOProvider registers the explicit mempool/fifo provider.
func RegisterFIFOProvider(host *plugin.Host) error {
	return registerProvider(host, "fifo", ImplementationFIFO)
}

// RegisterDAGProvider registers the dependency-indexed mempool/dag provider.
func RegisterDAGProvider(host *plugin.Host) error {
	return registerProvider(host, "dag", ImplementationDAG)
}

func registerProvider(
	host *plugin.Host,
	name string,
	implementation Implementation,
) error {
	return plugin.Register(
		host,
		plugin.Descriptor{
			Capability: plugin.CapabilityMempool,
			Name:       name,
			Description: fmt.Sprintf(
				"Dingo %s transaction mempool",
				implementation,
			),
		},
		func() ProviderConfig {
			return ProviderConfig{
				EvictionWatermark:    DefaultEvictionWatermark,
				RejectionWatermark:   DefaultRejectionWatermark,
				RevalidationDeltaCap: DefaultRevalidationDeltaCap,
			}
		},
		func(_ context.Context, cfg ProviderConfig, deps ProviderDependencies) (Service, plugin.Instance, error) {
			mempoolConfig := MempoolConfig{
				PromRegistry: deps.PromRegistry, Validator: deps.Validator,
				Logger: deps.Logger, EventBus: deps.EventBus,
				MempoolCapacity:      cfg.Capacity,
				EvictionWatermark:    cfg.EvictionWatermark,
				RejectionWatermark:   cfg.RejectionWatermark,
				RevalidationDeltaCap: cfg.RevalidationDeltaCap,
				ConsumerCacheBytes:   cfg.ConsumerCacheBytes,
				MaxAPISubmissions:    cfg.MaxAPISubmissions,
				Selection:            cfg.Selection,
				CurrentSlotFunc:      deps.CurrentSlotFunc,
				CapacityFunc:         deps.CapacityFunc,
			}
			var (
				service  Service
				instance plugin.Instance
				err      error
			)
			switch implementation {
			case ImplementationFIFO:
				fifo, fifoErr := NewFIFO(mempoolConfig)
				service, instance, err = fifo, fifo, fifoErr
			case ImplementationDAG:
				dag, dagErr := NewDAG(mempoolConfig)
				service, instance, err = dag, dag, dagErr
			default:
				return nil, nil, fmt.Errorf(
					"unknown mempool implementation %q",
					implementation,
				)
			}
			if err != nil {
				return nil, nil, err
			}
			return service, instance, nil
		},
	)
}

func (m *Mempool) processChainEvents(
	ctx context.Context,
	chainUpdateSubId event.EventSubscriberId,
	chainUpdateChan <-chan event.Event,
) {
	if m.eventBus == nil {
		return
	}
	defer func() {
		m.eventBus.Unsubscribe(chain.ChainUpdateEventType, chainUpdateSubId)
	}()
	runChainUpdateWorker(
		ctx,
		m.done,
		chainUpdateChan,
		30*time.Second,
		m.txValidationSettledChan,
		func(evt event.Event) {
			m.noteChainUpdateContext(ctx, evt)
			m.refreshCapacity()
			// Eviction does not depend on the overlay rebuild, which may be
			// skipped while a failed rebuild waits for its retry.
			m.evictConfirmed(ctx)
		},
		func() error {
			if err := m.rebuildAfterChainUpdate(ctx); err != nil {
				return err
			}
			if m.chainSyncPending() {
				return errChainSyncPending
			}
			return nil
		},
		func(err error) {
			if isLedgerSupersededError(err) {
				m.logger.Debug(
					"mempool overlay rebuild deferred after ledger update",
					"component", "mempool",
					"error", err,
				)
				return
			}
			m.logger.Error(
				"mempool overlay rebuild failed",
				"component", "mempool",
				"error", err,
			)
		},
	)
}

// txValidationSettledChan returns the validator's TxValidationSettledChan,
// or nil when it has none. The validator is read per attempt, like the
// rebuild reads it, not once when the worker starts.
func (m *Mempool) txValidationSettledChan() <-chan struct{} {
	provider, ok := m.validator.(TxValidationSettledProvider)
	if !ok {
		return nil
	}
	return provider.TxValidationSettledChan()
}

// noteChainUpdateContext records transactions confirmed by added blocks and
// retains transactions from rolled-back blocks for revalidation after the next
// rebuild.
func (m *Mempool) noteChainUpdateContext(ctx context.Context, evt event.Event) {
	switch data := evt.Data.(type) {
	case chain.ChainBlockEvent:
		m.noteChainTarget(data.Point, false)
		transactions := m.blockTransactions(ctx, data.Block)
		if len(transactions) == 0 {
			return
		}
		m.confirmedMu.Lock()
		defer m.confirmedMu.Unlock()
		if m.pendingConfirmed == nil {
			m.pendingConfirmed = make(
				map[string]uint64, len(transactions),
			)
		}
		for _, tx := range transactions {
			hash := tx.Hash().String()
			m.pendingConfirmed[hash] = data.Block.Slot
			delete(m.pendingRolledBack, hash)
			delete(m.pendingUnsettled, hash)
		}
	case chain.ChainRollbackEvent:
		m.noteChainTarget(data.Point, true)
		var transactions []MempoolTransaction
		for _, block := range slices.Backward(data.RolledBackBlocks) {
			for _, tx := range m.blockTransactions(ctx, block) {
				transactions = append(transactions, MempoolTransaction{
					Hash: tx.Hash().String(),
					Cbor: standaloneTransactionCbor(tx.Cbor()),
					Type: uint(tx.Type()),
				})
			}
		}
		m.confirmedMu.Lock()
		defer m.confirmedMu.Unlock()
		if m.pendingRolledBack == nil {
			m.pendingRolledBack = make(
				map[string]MempoolTransaction, len(transactions),
			)
		}
		if m.pendingUnsettled == nil && len(transactions) > 0 {
			m.pendingUnsettled = make(
				map[string]struct{}, len(transactions),
			)
		}
		newOrder := make([]string, 0, len(transactions))
		for _, tx := range transactions {
			delete(m.pendingConfirmed, tx.Hash)
			// A rolled-back block no longer confirms the transaction, so
			// its settled outputs and spent inputs must not outlive it.
			m.pendingUnsettled[tx.Hash] = struct{}{}
			if _, ok := m.pendingRolledBack[tx.Hash]; !ok {
				newOrder = append(newOrder, tx.Hash)
			}
			m.pendingRolledBack[tx.Hash] = tx
		}
		if len(newOrder) > 0 {
			m.pendingRolledBackOrder = append(
				newOrder, m.pendingRolledBackOrder...,
			)
		}
	}
}

// blockTransactions returns every transaction the ledger applies with b, in
// application order: the certified endorser-block closure a Leios certifying
// ranking block applies, then the block's own transactions.
func (m *Mempool) blockTransactions(
	ctx context.Context,
	b models.Block,
) []gledger.Transaction {
	if len(b.Cbor) == 0 {
		return nil
	}
	block, err := b.Decode()
	if err != nil {
		m.logger.Debug(
			"could not decode block to evict confirmed transactions",
			"component", "mempool",
			"error", err,
		)
		return nil
	}
	transactions := block.Transactions()
	provider, ok := m.validator.(CertifiedClosureProvider)
	if !ok {
		return transactions
	}
	closure, err := provider.CertifiedClosureTransactions(ctx, block)
	if err != nil {
		// Revalidation still drops the closure's transactions once the
		// ledger has applied it; only the early, confirmed eviction is lost.
		m.logger.Debug(
			"could not resolve certified endorser-block closure of block",
			"component", "mempool",
			"slot", b.Slot,
			"error", err,
		)
		return transactions
	}
	if len(closure) == 0 {
		return transactions
	}
	ret := make([]gledger.Transaction, 0, len(closure)+len(transactions))
	ret = append(ret, closure...)
	return append(ret, transactions...)
}

// standaloneTransactionCbor returns a transaction's CBOR in the standalone
// form the mempool admits, [body, witnesses, is_valid, auxiliary_data]. A
// Dijkstra endorser-block closure carries block_transaction CBOR, [body,
// witnesses, auxiliary_data, is_valid], with the validity flag last; that form
// is reordered. Any other encoding is returned as a copy.
func standaloneTransactionCbor(txCbor []byte) []byte {
	var parts []cbor.RawMessage
	if _, err := cbor.Decode(txCbor, &parts); err != nil || len(parts) != 4 {
		return slices.Clone(txCbor)
	}
	isBool := func(raw cbor.RawMessage) bool {
		return len(raw) == 1 && (raw[0] == 0xf4 || raw[0] == 0xf5)
	}
	if isBool(parts[2]) || !isBool(parts[3]) {
		return slices.Clone(txCbor)
	}
	parts[2], parts[3] = parts[3], parts[2]
	out, err := cbor.Encode(parts)
	if err != nil {
		return slices.Clone(txCbor)
	}
	return out
}

// evictConfirmed removes the transactions recorded as confirmed by added
// blocks and releases the settled transactions of rolled-back blocks.
func (m *Mempool) evictConfirmed(ctx context.Context) {
	m.confirmedMu.Lock()
	pending := m.pendingConfirmed
	m.pendingConfirmed = nil
	unsettle := m.pendingUnsettled
	m.pendingUnsettled = nil
	m.confirmedMu.Unlock()
	if len(pending) == 0 && len(unsettle) == 0 {
		return
	}
	m.removeConfirmed(ctx, pending, unsettle)
}

// rebuildAfterChainUpdate evicts confirmed transactions, rebuilds the pool,
// then revalidates transactions recovered from rolled-back blocks. Descendants
// of confirmed transactions stay and are judged against the selected chain.
func (m *Mempool) rebuildAfterChainUpdate(ctx context.Context) error {
	m.evictConfirmed(ctx)
	m.confirmedMu.Lock()
	rolledBack := m.pendingRolledBack
	rolledBackOrder := m.pendingRolledBackOrder
	m.confirmedMu.Unlock()
	if err := m.rebuildOverlay(ctx); err != nil {
		return err
	}
	m.confirmedMu.Lock()
	m.pendingRolledBack = nil
	m.pendingRolledBackOrder = nil
	m.confirmedMu.Unlock()
	for i, hash := range rolledBackOrder {
		tx, ok := rolledBack[hash]
		if !ok {
			continue
		}
		delete(rolledBack, hash)
		if err := m.AddTransaction(ctx, tx.Type, tx.Cbor); err != nil {
			if isRetryableRolledBackAdmissionError(err) {
				rolledBack[hash] = tx
				m.confirmedMu.Lock()
				m.pendingRolledBack = rolledBack
				m.pendingRolledBackOrder = slices.Clone(
					rolledBackOrder[i:],
				)
				m.confirmedMu.Unlock()
				return fmt.Errorf(
					"restore rolled-back transaction %s: %w", hash, err,
				)
			}
			m.logger.Debug(
				"rolled-back transaction is invalid on the selected chain",
				"component", "mempool",
				"tx_hash", hash,
				"error", err,
			)
			continue
		}
		m.logger.Debug(
			"restored rolled-back transaction",
			"component", "mempool",
			"tx_hash", hash,
		)
	}
	return nil
}

// isLedgerSupersededError reports whether a rebuild failed because the ledger
// moved under it, so a retry after the ledger settles can succeed.
func isLedgerSupersededError(err error) bool {
	return errors.Is(err, errValidationSnapshotChanged) ||
		errors.Is(err, ErrPendingStateMoved) ||
		errors.Is(err, errChainSyncPending) ||
		isValidationSuperseded(err)
}

func isRetryableRolledBackAdmissionError(err error) bool {
	return errors.Is(err, ErrPendingStateMoved) ||
		errors.Is(err, ErrInputResolution) ||
		errors.Is(err, ErrNilValidator) ||
		errors.Is(err, ErrMempoolStopped) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

func runChainUpdateWorker(
	ctx context.Context,
	done <-chan struct{},
	chainUpdateChan <-chan event.Event,
	revalidationInterval time.Duration,
	settled func() <-chan struct{},
	onUpdate func(event.Event),
	rebuild func() error,
	onError func(error),
) {
	lastValidationTime := time.Now()
	var retryTimer *time.Timer
	var retryTimerChan <-chan time.Time
	// settledChan is set while a rebuild that found the ledger mid-transition
	// waits for the ledger to settle. A chain update still rebuilds at once.
	var settledChan <-chan struct{}
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()
	for {
		select {
		case evt, ok := <-chainUpdateChan:
			if !ok {
				return
			}
			// Every update is seen here, including the ones the rebuild
			// below skips, so no block's transactions are missed.
			if onUpdate != nil {
				onUpdate(evt)
			}
			if retryTimerChan != nil {
				continue
			}
			// Preserve the queue-drain behavior on healthy rebuilds, while a
			// failed rebuild is retried only after its cooldown expires.
			if time.Since(lastValidationTime) < revalidationInterval &&
				len(chainUpdateChan) > 0 {
				continue
			}
		case <-retryTimerChan:
			retryTimer = nil
			retryTimerChan = nil
		case <-settledChan:
			// A queued chain update rebuilds once the queue drains, so
			// a retry now would only repeat that work.
			if len(chainUpdateChan) > 0 {
				settledChan = nil
				continue
			}
		case <-done:
			return
		case <-ctx.Done():
			return
		}
		settledChan = nil
		// Obtained before the attempt, so a ledger publication during it
		// closes the channel the retry waits on and cannot be missed.
		var settle <-chan struct{}
		if settled != nil {
			settle = settled()
		}
		if err := rebuild(); err != nil {
			onError(err)
			// A rebuild superseded by the ledger's own application of the
			// update is not a fault: it is retried when the ledger settles,
			// so the update's verdicts (an expired validity interval, say)
			// are not held back by the failure cooldown, during which every
			// later chain update would also be skipped. Each retry waits for
			// a further publication and gives way to queued chain updates,
			// so retries run no more often than the ledger publishes and no
			// more often than chain updates would rebuild.
			if settle != nil && isLedgerSupersededError(err) {
				settledChan = settle
			} else {
				retryTimer = time.NewTimer(revalidationInterval)
				retryTimerChan = retryTimer.C
			}
		}
		lastValidationTime = time.Now()
	}
}

const maxRevalidationCatchupRounds = 16

// maxAdmissionReconciles bounds how often one admission rebuilds the pool
// because the ledger moved under it.
const maxAdmissionReconciles = 2

// clientSettleWait bounds how long a client submission (WithAPISubmission or
// WithClientSubmission) keeps retrying while the ledger moves under its
// admission.
const clientSettleWait = 5 * time.Second

// ErrValidationPanic marks an error that stands in for a panic raised while
// validating a transaction.
var ErrValidationPanic = errors.New("mempool: transaction validation panicked")

// ErrPendingStateMoved is returned by AddTransaction when the ledger kept
// publishing new state while the transaction was being admitted, so no
// verdict was reached. It is not a rejection: the same transaction may be admitted
// once the ledger settles. A client submission is retried for clientSettleWait
// before it gets this error, if the validator is a TxValidationSettledProvider.
var ErrPendingStateMoved = errors.New(
	"mempool: ledger moved since pending transactions were validated",
)

// validationSupersededError is implemented by a validator error that means
// the ledger advanced past the state the validation read. Such an error is
// transient: the pool retries when the ledger settles instead of treating it
// as a fault or rejecting a submission. The ledger package implements it
// without importing the mempool, which its architecture rules forbid.
type validationSupersededError interface {
	error
	ValidationSuperseded() bool
}

func isValidationSuperseded(err error) bool {
	var superseded validationSupersededError
	return errors.As(err, &superseded) && superseded.ValidationSuperseded()
}

var errValidationSnapshotChanged = errors.New(
	"mempool: ledger snapshot changed during revalidation",
)

// errSettledOutputsReleased means a mutation replayed onto a revalidation
// candidate released settled outputs while the candidate held pending
// transactions, which may have been validated against them. The rebuild
// starts again from the live pool, which no longer holds them.
var errSettledOutputsReleased = fmt.Errorf(
	"%w: settled outputs were released under pending transactions",
	errValidationSnapshotChanged,
)

var errRevalidationJournalOverflow = errors.New(
	"mempool: revalidation mutation journal overflow",
)

// errRevalidationCatchup means the catch-up loop ran out of rounds. It is a
// defensive guard that no current path reaches, kept so that exhausting the
// budget degrades into a retryable no-op with the live pool intact rather than
// falling through to undefined behaviour.
//
// It is unreachable because recordMutationLocked bumps mutationSeq and appends
// to the journal together whenever the journal is active and under cap. So the
// one round-consuming path that does not itself enlarge the budget, the
// finalise race at mutationSeq != liveSeq, implies a journal entry that makes
// the next round observe pending > 0, which extends the budget past the current
// round. The remaining case, a mutation that bumps the sequence without
// appending because the journal is full, sets journalOverflow, and the loop
// tests that before anything else and returns
// errRevalidationJournalOverflow.
var errRevalidationCatchup = errors.New(
	"mempool: revalidation exhausted its catch-up budget",
)

// rebuildOverlay re-validates all pending TXs against a stable ledger snapshot
// in a private overlay. Admissions and removals continue against the live
// overlay and are replayed from an ordered journal before the candidate is
// swapped in during a short mutation-lock hold.
func (m *Mempool) rebuildOverlay(ctx context.Context) error {
	observations := newMutationObservations()
	defer emitCollectedMutations(ctx, observations)
	if m.validator == nil {
		return ErrNilValidator
	}
	m.rebuildMutex.Lock()
	defer m.rebuildMutex.Unlock()
	return m.rebuildOverlayLocked(ctx, observations, time.Time{})
}

// reconcileOverlay rebuilds the pool for an admission that validated against
// seen, unless a rebuild has replaced seen since. Without that check every
// admission that raced the same ledger move would rebuild the whole pool.
func (m *Mempool) reconcileOverlay(
	ctx context.Context,
	seen *utxoOverlay,
	retryDeadline time.Time,
) error {
	observations := newMutationObservations()
	defer emitCollectedMutations(ctx, observations)
	if m.validator == nil {
		return ErrNilValidator
	}
	m.rebuildMutex.Lock()
	defer m.rebuildMutex.Unlock()
	m.RLock()
	replaced := m.overlay != seen
	m.RUnlock()
	if replaced {
		return nil
	}
	return m.rebuildOverlayLocked(ctx, observations, retryDeadline)
}

// rebuildOverlayLocked runs rebuildOverlay with rebuildMutex held.
func (m *Mempool) rebuildOverlayLocked(
	ctx context.Context,
	observations *[]mutationObservation,
	retryDeadline time.Time,
) error {
	// A ledger publication racing the batch invalidates its pinned view. Retry
	// once from the new live pool; a later chain event provides further retries
	// without allowing a busy chain to spin here indefinitely.
	for attempt := range 2 {
		// Waiting for rebuildMutex or the first pass can use up the
		// admission's budget. Chain updates have no admission deadline.
		if admissionRetryExpired(retryDeadline) {
			return ErrPendingStateMoved
		}
		events, err := m.rebuildOverlayAttempt(ctx, observations)
		if errors.Is(err, errValidationSnapshotChanged) && attempt == 0 {
			continue
		}
		if errors.Is(err, errRevalidationCatchup) {
			// Defensive: no current path produces this. The live pool is
			// unchanged either way, and a later chain update retries.
			return nil
		}
		if err != nil {
			return err
		}
		if m.eventBus != nil {
			for _, evt := range events {
				m.eventBus.Publish(RemoveTransactionEventType, evt)
			}
		}
		return nil
	}
	return errValidationSnapshotChanged
}

// openRebuild releases the settled transactions the applied tip no longer
// covers, then reads what the rebuild starts from and opens the mutation
// journal. It holds mutationMutex for its whole body, so that no mutation
// lands between the release and the read, and a panic in a ledger read
// releases it.
func (m *Mempool) openRebuild() (rebuildStart, error) {
	m.mutationMutex.Lock()
	defer m.mutationMutex.Unlock()

	start, err := m.readRebuildStart()
	if err != nil || len(start.unsettled) == 0 {
		return start, err
	}

	// If some settled transactions lost their block, then release them before
	// the session opens, so that the session holds every block whose settled
	// transactions are released.
	m.releaseUnsettled(start.unsettled)

	return m.reopenRebuildStart()
}

// readRebuildStart reads the applied tip and, if it covers every settled
// transaction, what the rebuild starts from, all under one read lock. The
// caller must hold mutationMutex.
func (m *Mempool) readRebuildStart() (rebuildStart, error) {
	m.RLock()
	defer m.RUnlock()

	if m.stopped {
		return rebuildStart{}, ErrMempoolStopped
	}

	// Read the applied tip before the validation session opens, so the
	// session holds every block whose settled transactions are released.
	if len(m.overlay.settled) > 0 {
		_, unsettled := m.settledChangeLocked(nil, nil)
		if len(unsettled) > 0 {
			return rebuildStart{unsettled: unsettled}, nil
		}
	}

	return m.rebuildStartLocked(), nil
}

// releaseUnsettled removes unsettled from the overlay's settled transactions
// and records the change, unless the pool has stopped. The caller must hold
// mutationMutex.
func (m *Mempool) releaseUnsettled(unsettled map[string]struct{}) {
	m.Lock()
	defer m.Unlock()

	if m.stopped {
		return
	}

	m.overlay.updateSettled(nil, nil, unsettled)
	m.recordMutationLocked(mempoolMutation{unsettled: unsettled})
}

// reopenRebuildStart reads what the rebuild starts from after a release. The
// caller must hold mutationMutex.
func (m *Mempool) reopenRebuildStart() (rebuildStart, error) {
	m.RLock()
	defer m.RUnlock()

	if m.stopped {
		return rebuildStart{}, ErrMempoolStopped
	}

	return m.rebuildStartLocked(), nil
}

// rebuildStartLocked copies the overlay and the pool index, and opens the
// mutation journal at the current sequence number. The caller must hold
// mutationMutex and the pool read lock.
func (m *Mempool) rebuildStartLocked() rebuildStart {
	baseTxs := make(map[string]*MempoolTransaction, len(m.txByHash))
	maps.Copy(baseTxs, m.txByHash)

	m.mutationJournal = nil
	m.journalActive = true
	m.journalOverflow = false

	return rebuildStart{
		base:     slices.Clone(m.overlay.applied),
		settled:  slices.Clone(m.overlay.settled),
		baseTxs:  baseTxs,
		startSeq: m.mutationSeq,
	}
}

func (m *Mempool) rebuildOverlayAttempt(
	ctx context.Context,
	observations *[]mutationObservation,
) ([]event.Event, error) {
	start, openErr := m.openRebuild()
	if openErr != nil {
		return nil, openErr
	}

	base, settled, baseTxs, startSeq := start.base, start.settled,
		start.baseTxs, start.startSeq

	finishJournal := func() {
		m.mutationMutex.Lock()
		defer m.mutationMutex.Unlock()

		m.journalActive = false
		m.mutationJournal = nil
		m.journalOverflow = false
	}

	var events []event.Event
	var appliedLookup func([]byte) (bool, error)
	ctx, verdict := tracing.BeginValidationObservation(ctx)
	var removalVerdicts map[string]string
	if verdict != nil {
		removalVerdicts = make(map[string]string)
	}
	err := m.withTxValidationSession(ctx, func(
		validate func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error {
		// A validation that fails because the caller's context ended judged
		// nothing about the transaction, so the attempt must not commit: it
		// would drop the transaction and every descendant as invalid. The
		// caller is often one peer's admission, cancelled when that peer
		// disconnects, while the pool it would empty serves every peer.
		//
		// The panic guard sits inside this check, so that a validation that
		// panics after the context ended counts as cancelled too; outside it,
		// the panic would reject the transaction and the attempt would commit.
		// A panic under a live context rejects that transaction only, so that
		// a poisoned transaction does not fail every later rebuild.
		var cancelled error
		{
			judge := validate
			validate = func(tx gledger.Transaction, consumed map[utxoref.Key]struct{}, created map[utxoref.Key]lcommon.Utxo, accounts *utxoref.StateOverlay) error {
				err := guardValidation(func() error {
					return judge(tx, consumed, created, accounts)
				})
				if err != nil && cancelled == nil && ctx.Err() != nil {
					cancelled = context.Cause(ctx)
				}
				return err
			}
		}
		if verdict != nil {
			originalValidate := validate
			validate = func(tx gledger.Transaction, consumed map[utxoref.Key]struct{}, created map[utxoref.Key]lcommon.Utxo, accounts *utxoref.StateOverlay) error {
				verdict.Reset()
				err := originalValidate(tx, consumed, created, accounts)
				if err != nil {
					removalVerdicts[tx.Hash().String()] = verdict.Outcome()
				}
				return err
			}
		}
		candidate := newSettledRevalidationCandidate(
			m.unappliedSettled(settled),
		)
		for window := range slices.Chunk(base, preverifyWindow) {
			decoded := m.preverifySignatures(ctx, window, baseTxs)
			for i, at := range window {
				m.revalidateDecodedTx(
					candidate, at, baseTxs[at.hash], decoded[i], validate,
				)
			}
		}

		appliedSeq := startSeq
		catchupRounds := maxRevalidationCatchupRounds
		for round := 0; round < catchupRounds; round++ {
			if cancelled != nil {
				return cancelled
			}
			window, err := m.readCatchupWindow(appliedSeq)
			if err != nil {
				return err
			}

			// If no mutation landed since the last round, then the candidate is
			// current and is committed, so that the rebuild ends.
			if window.pending == 0 {
				liveOrder := window.liveOrder

				// Precompute cursor translations outside both mempool locks.
				// prefixValid[n] is the number of candidate transactions in
				// the first n entries of the current live FIFO.
				prefixValid := make([]int, len(liveOrder)+1)
				for i, tx := range liveOrder {
					prefixValid[i+1] = prefixValid[i]
					if _, ok := candidate.txByHash[tx.Hash]; ok {
						prefixValid[i+1]++
					}
				}

				invalidHashes := make([]string, 0, len(candidate.invalid))
				for _, tx := range slices.Backward(liveOrder) {
					if _, invalid := candidate.invalid[tx.Hash]; invalid {
						invalidHashes = append(invalidHashes, tx.Hash)
					}
				}

				removalKinds := classifyRevalidationRemovals(
					invalidHashes,
					appliedLookup,
					removalVerdicts,
				)

				commit := rebuildCommit{
					candidate:     candidate,
					liveSeq:       window.liveSeq,
					prefixValid:   prefixValid,
					invalidHashes: invalidHashes,
					removalKinds:  removalKinds,
					observations:  observations,
				}

				done, err := m.commitRebuild(
					commit, stillCurrent, commitIfCurrent,
				)
				if err != nil {
					return err
				}

				// If a mutation landed between the read and the commit, then
				// the round runs again, so that it replays that mutation.
				if !done.committed {
					continue
				}

				events = done.events
				for _, hash := range invalidHashes {
					m.logger.Warn(
						"transaction failed re-validation and was dropped from the mempool",
						"component",
						"mempool",
						"tx_hash",
						hash,
						"error",
						candidate.invalid[hash],
					)
				}

				return nil
			}

			delta, pending := window.delta, window.pending

			// Scale the total budget to the observed backlog while keeping
			// each replay round bounded. New mutations can extend this budget
			// again until the journal overflows.
			if requiredRounds := catchupBudget(
				round, pending, m.revalidationDeltaCap,
			); requiredRounds > catchupRounds {
				catchupRounds = requiredRounds
			}
			// delta is already bounded to revalidationDeltaCap by
			// mutationWindow, so the loop can observe and reconcile mutations
			// that arrive while it replays.
			for _, mutation := range delta {
				if mutation.stopped {
					return ErrMempoolStopped
				}
				if candidate.overlay.releasesSettledUnderPool(
					mutation.unsettled, mutation.removed,
				) {
					return errSettledOutputsReleased
				}
				candidate.removeAndSettle(
					mutation.removed, mutation.settled, mutation.unsettled,
				)
				if mutation.added != nil {
					m.revalidateAppliedTx(
						candidate,
						*mutation.added,
						mutation.addedTx,
						validate,
					)
				}
				appliedSeq = mutation.seq
			}
		}
		return errRevalidationCatchup
	}, &appliedLookup)
	if err != nil {
		finishJournal()
		return nil, err
	}
	return events, nil
}

// readCatchupWindow reads, under mutationMutex, the mutations recorded since
// appliedSeq, and when there are none the live pool order. It releases
// mutationMutex and the pool read lock by defer, so that a panic its caller
// recovers leaves both free.
func (m *Mempool) readCatchupWindow(appliedSeq uint64) (catchupWindow, error) {
	m.mutationMutex.Lock()
	defer m.mutationMutex.Unlock()

	if m.journalOverflow {
		return catchupWindow{}, errRevalidationJournalOverflow
	}

	delta, pending := mutationWindow(
		m.mutationJournal, appliedSeq, m.revalidationDeltaCap,
	)
	if pending != 0 {
		return catchupWindow{delta: delta, pending: pending}, nil
	}

	liveOrder, liveSeq := m.readLiveOrder()

	return catchupWindow{
		delta:     delta,
		liveOrder: liveOrder,
		liveSeq:   liveSeq,
	}, nil
}

// readLiveOrder copies the pool's admission order and reads the mutation
// sequence number under the pool read lock, released by defer. The caller
// holds mutationMutex.
func (m *Mempool) readLiveOrder() ([]*MempoolTransaction, uint64) {
	m.RLock()
	defer m.RUnlock()

	return slices.Clone(m.transactions), m.mutationSeq
}

// commitRebuild installs a caught-up rebuild under mutationMutex, if no
// mutation landed since the catch-up read and the validation snapshot is
// still current, then closes the mutation journal. When a mutation did land,
// it returns at once with the journal still open, so that the next round
// replays that mutation. mutationMutex is released by defer, so that a panic
// its caller recovers leaves it free.
func (m *Mempool) commitRebuild(
	c rebuildCommit,
	stillCurrent func() bool,
	commitIfCurrent func(func() error) (bool, error),
) (rebuildCommitted, error) {
	m.mutationMutex.Lock()
	defer m.mutationMutex.Unlock()

	if m.mutationSeq != c.liveSeq {
		return rebuildCommitted{}, nil
	}

	if !stillCurrent() {
		m.journalActive = false
		m.mutationJournal = nil
		m.journalOverflow = false

		return rebuildCommitted{}, errValidationSnapshotChanged
	}

	var events []event.Event

	committed, err := commitIfCurrent(func() error {
		var installErr error
		events, installErr = m.installRebuild(c)

		return installErr
	})

	// The journal closes whether or not the commit ran: a rebuild that did
	// not commit is retried from a fresh read.
	m.journalActive = false
	m.mutationJournal = nil
	m.journalOverflow = false
	if err != nil {
		return rebuildCommitted{}, err
	}

	if !committed {
		return rebuildCommitted{}, errValidationSnapshotChanged
	}

	if len(c.invalidHashes) > 0 {
		removed := make(map[string]struct{}, len(c.invalidHashes))
		for _, hash := range c.invalidHashes {
			removed[hash] = struct{}{}
		}

		m.recordMutationLocked(mempoolMutation{removed: removed})
	}

	return rebuildCommitted{committed: true, events: events}, nil
}

// installRebuild replaces the pool with a rebuild's candidate under the pool
// lock and consumersMutex, translating each consumer's cursor, and returns
// the removal events to publish. Both locks are released by defer, so that a
// panic its caller recovers leaves both free. The caller holds
// mutationMutex.
func (m *Mempool) installRebuild(c rebuildCommit) ([]event.Event, error) {
	m.Lock()
	defer m.Unlock()

	if m.stopped {
		return nil, ErrMempoolStopped
	}

	m.consumersMutex.Lock()
	defer m.consumersMutex.Unlock()

	for _, consumer := range m.consumers {
		consumer.remapCursor(c.prefixValid)
	}

	var events []event.Event
	if m.eventBus != nil {
		for _, hash := range c.invalidHashes {
			events = append(events, event.NewEvent(
				RemoveTransactionEventType,
				RemoveTransactionEvent{Hash: hash},
			))
		}
	}

	candidate := c.candidate
	m.overlay = candidate.overlay
	m.transactions = candidate.transactions
	m.txByHash = candidate.txByHash
	m.addresses.rebuild(candidate.transactions)
	m.currentSizeBytes = candidate.sizeBytes
	m.transactionCborBytes = candidate.cborBytes
	if m.dag != nil {
		m.dag.rebuild(candidate.overlay.applied)
	}

	if m.noteSyncedTipLocked() {
		m.notifySnapshotChanged()
	}
	m.notifyHeadroomChangedLocked()
	m.metrics.txsInMempool.Set(float64(len(candidate.transactions)))
	m.metrics.mempoolBytes.Set(float64(candidate.sizeBytes))
	m.captureRevalidationLocked(
		c.invalidHashes,
		c.removalKinds,
		c.observations,
	)

	return events, nil
}

// mutationWindow returns up to limit mutations recorded after seq, together
// with the total number pending after seq. The returned window is never nil.
//
// Only the window is cloned. A caller that applies at most limit entries per
// round must not pay a scan of the whole journal plus a clone of its entire
// remaining suffix on every round: the journal holds up to
// defaultRevalidationJournalCap entries and this runs under mutationMutex,
// where that copy blocks admissions and removals. Journal seqs increase
// monotonically (recordMutationLocked appends with an incrementing seq), so the
// window start is a binary search.
func mutationWindow(
	journal []mempoolMutation,
	seq uint64,
	limit int,
) (window []mempoolMutation, pending int) {
	if limit < 1 {
		limit = 1
	}
	idx := sort.Search(len(journal), func(i int) bool {
		return journal[i].seq > seq
	})
	pending = len(journal) - idx
	end := min(idx+limit, len(journal))
	window = slices.Clone(journal[idx:end])
	if window == nil {
		// slices.Clone yields nil for an empty result. Return an empty slice
		// instead so the window is never nil, which keeps callers (and
		// nilaway) from having to distinguish the two.
		window = []mempoolMutation{}
	}
	return window, pending
}

// catchupBudget returns the total round budget needed to drain pending
// mutations at deltaCap per round, given the loop is already at round.
//
// Rounds already spent must be included. Without them, a backlog arriving late
// in an already-enlarged budget computes a total no larger than the current one,
// so the budget does not grow and the loop bails with errRevalidationCatchup
// even though the work would have fit.
//
// Note this means the budget never ends the loop while work remains: with
// pending > 0 the result always exceeds round, by at least
// maxRevalidationCatchupRounds. Termination therefore comes from sampling an
// empty journal, from the journal cap, or from a replay error, not from this
// number. The journal cap is the real bound on a sustained arrival rate, and
// errRevalidationCatchup is consequently unreachable; see its declaration.
func catchupBudget(round, pending, deltaCap int) int {
	if deltaCap < 1 {
		deltaCap = 1
	}
	return round + (pending+deltaCap-1)/deltaCap + maxRevalidationCatchupRounds
}

const (
	// preverifyWindow bounds how many decoded transactions a rebuild holds
	// ahead of its ordered validation.
	preverifyWindow = 256
	// maxPreverifyWorkers matches the bound on Leios candidate preparation.
	maxPreverifyWorkers = 8
)

// preverifySignatures decodes the window's transactions and verifies their
// signatures concurrently, ahead of the ordered validation. It returns the
// decoded transactions by position, leaving nil where there is none: without a
// SignaturePreverifier, or for a transaction revalidateDecodedTx must report
// as missing or undecodable.
func (m *Mempool) preverifySignatures(
	ctx context.Context,
	window []appliedTx,
	txs map[string]*MempoolTransaction,
) []gledger.Transaction {
	decoded := make([]gledger.Transaction, len(window))
	preverifier, ok := m.validator.(SignaturePreverifier)
	if !ok {
		return decoded
	}
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(runtime.GOMAXPROCS(0), maxPreverifyWorkers, len(window)) {
		workers.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1) - 1)
				if i >= len(window) {
					return
				}
				tx := txs[window[i].hash]
				if tx == nil {
					continue
				}
				// A panic here would end the process. Validation meets the
				// same transaction and rejects it under its own guard.
				_ = guardValidation(func() error {
					tmpTx, err := safedecode.Transaction(
						window[i].txType,
						tx.Cbor,
					)
					if err != nil {
						return err
					}
					decoded[i] = tmpTx
					preverifier.PreverifyTransactionSignatures(tmpTx)
					return nil
				})
			}
		})
	}
	workers.Wait()
	return decoded
}

func (m *Mempool) revalidateAppliedTx(
	candidate *revalidationCandidate,
	at appliedTx,
	tx *MempoolTransaction,
	validate func(
		gledger.Transaction,
		map[utxoref.Key]struct{},
		map[utxoref.Key]lcommon.Utxo,
		*utxoref.StateOverlay,
	) error,
) {
	m.revalidateDecodedTx(candidate, at, tx, nil, validate)
}

// revalidateDecodedTx is revalidateAppliedTx for a transaction that may
// already be decoded; a nil tmpTx is decoded here.
func (m *Mempool) revalidateDecodedTx(
	candidate *revalidationCandidate,
	at appliedTx,
	tx *MempoolTransaction,
	tmpTx gledger.Transaction,
	validate func(
		gledger.Transaction,
		map[utxoref.Key]struct{},
		map[utxoref.Key]lcommon.Utxo,
		*utxoref.StateOverlay,
	) error,
) {
	if tx == nil {
		// There is no transaction body to record in candidate.invalid, but its
		// created outputs must still invalidate every dependent transaction.
		candidate.reject(at, nil, nil)
		m.logger.Warn(
			"overlay applied transaction is missing from transaction index during re-validation",
			"component",
			"mempool",
			"tx_hash",
			at.hash,
			"tx_type",
			at.txType,
		)
		return
	}
	if tmpTx == nil {
		var err error
		tmpTx, err = safedecode.Transaction(at.txType, tx.Cbor)
		if err != nil {
			candidate.reject(at, tx, fmt.Errorf("decode transaction: %w", err))
			return
		}
	}
	// validate converts a panic into an error itself, in rebuildOverlayAttempt,
	// where it can tell a panic after cancellation from a rejection.
	if err := validate(
		tmpTx,
		candidate.overlay.consumed,
		candidate.overlay.created,
		candidate.overlay.accounts,
	); err != nil {
		candidate.reject(at, tx, err)
		return
	}
	candidate.add(at, tx, tmpTx)
}

func (m *Mempool) withTxValidationSession(ctx context.Context,
	fn func(
		validate func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error,
	appliedLookup *func([]byte) (bool, error),
) error {
	return guardValidation(func() error {
		if tracing.Complete() {
			withSession := m.withResolvingTxValidationSession
			if provider, ok := m.validator.(ResolvingTxRevalidationSessionProvider); ok {
				withSession = provider.WithResolvingTxRevalidationSession
			}
			return withSession(ctx, func(
				validate func(
					gledger.Transaction,
					map[utxoref.Key]struct{},
					map[utxoref.Key]lcommon.Utxo,
					*utxoref.StateOverlay,
				) error,
				stillCurrent func() bool,
				commitIfCurrent func(func() error) (bool, error),
				_ func([]models.UtxoId) ([]models.Utxo, error),
				isApplied func([]byte) (bool, error),
			) error {
				*appliedLookup = isApplied
				return fn(validate, stillCurrent, commitIfCurrent)
			})
		}
		if withSession := m.plainTxValidationSession(); withSession != nil {
			return withSession(ctx, fn)
		}
		return fn(
			m.validator.ValidateTxWithOverlay,
			func() bool { return true },
			func(commit func() error) (bool, error) { return true, commit() },
		)
	})
}

// plainTxValidationSession returns the validator's session without a
// resolver, preferring the one judged at the slot after the applied tip, or
// nil when the validator offers no session.
func (m *Mempool) plainTxValidationSession() func(
	context.Context,
	func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
	) error,
) error {
	if provider, ok := m.validator.(MempoolTxValidationSessionProvider); ok {
		return provider.WithMempoolTxValidationSession
	}
	if provider, ok := m.validator.(TxValidationSessionProvider); ok {
		return provider.WithTxValidationSession
	}
	return nil
}

// withResolvingTxValidationSession runs an admission's validation session,
// with a resolver for confirmed outputs when the validator offers one that
// is safe there. A session that resolves through its own snapshot is used
// as is. A plain session gets no resolver: a separate lookup inside it would
// need a second storage connection while the session holds one, and
// sessions open before the mutation gate, so as many admissions as the read
// pool has connections would wait on each other. Without sessions, a
// UtxoResolver is used directly.
func (m *Mempool) withResolvingTxValidationSession(ctx context.Context,
	fn func(
		validate func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
		resolve func([]models.UtxoId) ([]models.Utxo, error),
		isApplied func([]byte) (bool, error),
	) error,
) error {
	return guardValidation(func() error {
		if provider, ok := m.validator.(ResolvingTxValidationSessionProvider); ok {
			return provider.WithResolvingTxValidationSession(ctx, fn)
		}
		withSession := m.plainTxValidationSession()
		if withSession != nil {
			return withSession(ctx, func(
				validate func(
					gledger.Transaction,
					map[utxoref.Key]struct{},
					map[utxoref.Key]lcommon.Utxo,
					*utxoref.StateOverlay,
				) error,
				stillCurrent func() bool,
				commitIfCurrent func(func() error) (bool, error),
			) error {
				return fn(validate, stillCurrent, commitIfCurrent, nil, nil)
			})
		}
		var resolve func([]models.UtxoId) ([]models.Utxo, error)
		if resolver, ok := m.validator.(UtxoResolver); ok {
			resolve = resolver.UtxosByRefs
		}
		return fn(
			m.validator.ValidateTxWithOverlay,
			func() bool { return true },
			func(commit func() error) (bool, error) { return true, commit() },
			resolve,
			nil,
		)
	})
}

// expireTransactions periodically removes transactions that have
// exceeded the configured TTL. It runs every cleanupInterval and
// stops when the done channel is closed.
func (m *Mempool) expireTransactions(ctx context.Context) {
	if m.cleanupInterval <= 0 {
		return
	}
	ticker := time.NewTicker(m.cleanupInterval)
	defer ticker.Stop()
	// rebuildPending carries a rebuild owed for a settled release across
	// ticks until one succeeds: the release is not repeated.
	rebuildPending := false
	for {
		select {
		case <-ticker.C:
			m.refreshCapacity()
			m.removeExpiredTransactions(ctx)
			// Bound settled transactions when no chain update arrives to
			// release them, and judge the pool again when that takes
			// outputs pending transactions may depend on.
			if m.releaseSettled() {
				rebuildPending = true
			}
			if rebuildPending {
				err := m.rebuildOverlay(ctx)
				rebuildPending = err != nil
				if err != nil && ctx.Err() == nil {
					m.logger.Debug(
						"mempool overlay rebuild after settled release failed",
						"component", "mempool",
						"error", err,
					)
				}
			}
		case <-m.done:
			return
		}
	}
}

// removeExpiredTransactions removes all transactions whose LastSeen
// is older than the configured TTL. The TTL check and removal happen
// atomically under the write lock to prevent TOCTOU races with
// AddTransaction refreshing LastSeen. Events are published outside
// the lock (MEM-03).
func (m *Mempool) removeExpiredTransactions(ctx context.Context) {
	var observations []mutationObservation
	defer func() { emitMutationObservations(ctx, observations) }()
	now := time.Now()
	var events []event.Event
	var removedCount int
	m.mutationMutex.Lock()
	m.Lock()
	m.consumersMutex.Lock()
	// Collect expired transaction hashes
	expiredHashes := make(map[string]struct{})
	for _, tx := range m.transactions {
		if now.Sub(tx.LastSeen) > m.transactionTTL {
			m.logger.Info(
				"removing expired transaction",
				"component", "mempool",
				"tx_hash", tx.Hash,
				"age", now.Sub(tx.LastSeen).String(),
			)
			expiredHashes[tx.Hash] = struct{}{}
		}
	}
	directExpiredCount := len(expiredHashes)
	if directExpiredCount > 0 {
		var directExpired map[string]struct{}
		if tracing.Complete() {
			directExpired = maps.Clone(expiredHashes)
		}
		var pruned []string
		if m.dag != nil {
			allExpired := m.dag.descendants(expiredHashes)
			for hash := range allExpired {
				if _, direct := expiredHashes[hash]; !direct {
					pruned = append(pruned, hash)
				}
			}
			expiredHashes = allExpired
			m.overlay.removeByHashes(expiredHashes)
			m.dag.remove(expiredHashes)
		} else {
			// Remove from overlay with descendant pruning.
			pruned = m.overlay.removeBatchWithDescendants(expiredHashes)
			// Add pruned descendants to the removal set.
			for _, h := range pruned {
				expiredHashes[h] = struct{}{}
			}
		}
		// Remove all from transactions list (backward for safe index handling)
		for i, v := range slices.Backward(m.transactions) {
			if _, ok := expiredHashes[v.Hash]; ok {
				cause := "expired"
				if directExpired != nil {
					if _, direct := directExpired[v.Hash]; !direct {
						cause = "expiry_invalidated_descendant"
					}
				}
				evt := m.removeTransactionByIndexLocked(i, cause, &observations)
				removedCount++
				if evt != nil {
					events = append(events, *evt)
				}
			}
		}
		m.recordMutationLocked(
			mempoolMutation{removed: maps.Clone(expiredHashes)},
		)
		if len(pruned) > 0 {
			m.logger.Debug(
				"pruned orphaned descendant transactions during expiry",
				"component", "mempool",
				"pruned_count", len(pruned),
			)
		}
	}
	m.consumersMutex.Unlock()
	m.Unlock()
	m.mutationMutex.Unlock()
	// MEM-03: Publish events outside locks
	if m.eventBus != nil {
		for _, evt := range events {
			m.eventBus.Publish(RemoveTransactionEventType, evt)
		}
	}
	if removedCount > 0 {
		m.metrics.txsExpired.Add(float64(removedCount))
		m.logger.Debug(
			"expired transactions removed from mempool",
			"component", "mempool",
			"expired_count", directExpiredCount,
			"total_removed", removedCount,
		)
	}
}

func (m *Mempool) AddTransaction(
	ctx context.Context,
	txType uint,
	txBytes []byte,
) (err error) {
	ctx, admission := tracing.BeginAdmissionAttempt(ctx)
	ctx, validationVerdict := tracing.BeginValidationObservation(ctx)
	var admissionHash string
	invalidSubmission := false
	defer func() {
		if admission != nil {
			admission.Finish(
				admissionHash,
				admissionOutcome(err, invalidSubmission, validationVerdict),
			)
		}
	}()
	// A transaction's trace is derived from its hash, which is only known
	// once it decodes; the span is started then, backdated to here.
	received := time.Now()
	var span trace.Span
	defer func() {
		if span == nil || !span.IsRecording() {
			return
		}
		result := "accepted"
		switch {
		case errors.Is(err, ErrNilValidator),
			errors.Is(err, ErrMempoolStopped):
			// Infrastructure faults, not verdicts on the transaction.
			result = "unavailable"
		case errors.Is(err, ErrTransactionAlreadyApplied):
			result = "already_applied"
		case err != nil:
			result = "rejected"
		}
		span.SetAttributes(
			attribute.String("mempool.validation_result", result),
		)
		tracing.End(span, err)
	}()
	if m.validator == nil {
		// Wrap the package sentinel rather than building a fresh error, so
		// callers can classify this the same way they classify the other
		// operations that require a validator (newMempool and
		// rebuildOverlay). It is an infrastructure fault, not a rejected
		// transaction, and an API surface has to be able to tell them apart.
		return fmt.Errorf("%w in AddTransaction", ErrNilValidator)
	}
	if err := m.rejectOversizedTx(txType, txBytes); err != nil {
		invalidSubmission = true
		return err
	}
	slots := m.submissionSlots
	if isAPISubmission(ctx) {
		slots = m.apiSubmissionSlots
	}
	release, err := m.waitSubmissionSlot(ctx, slots)
	if err != nil {
		return err
	}
	defer func() { release() }()
	// Decode transaction outside the lock (CPU-bound, no shared state)
	tmpTx, err := safedecode.Transaction(txType, txBytes)
	if err != nil {
		invalidSubmission = true
		return fmt.Errorf("decode transaction: %w", err)
	}
	if isAPISubmission(ctx) {
		// The guess is an older era when the newer ones refuse the bytes, yet
		// the older decoder reads what only a newer era introduced.
		if newer, ok := safedecode.InNewerEra(txType, tmpTx, txBytes); ok {
			tmpTx, txType = newer, uint(
				newer.Type(),
			) // #nosec G115 -- era index
		}
	}
	if admission != nil {
		admissionHash = tmpTx.Hash().String()
		admission.SetHash(admissionHash)
	}
	// A wait for room can outlast a hard fork, so the decoded transaction is
	// kept to prepare again for the era the ledger reaches.
	decodedTx, decodedType, decodedBytes := tmpTx, txType, txBytes
	var invalid bool
	tmpTx, txType, txBytes, invalid, err = m.prepareSubmittedTx(
		ctx, decodedTx, decodedType, decodedBytes,
	)
	if err != nil {
		invalidSubmission = invalid
		return err
	}
	txHashRaw := tmpTx.Hash()
	ctx, span = tracing.StartTx(
		ctx,
		"tx.mempool_add",
		txHashRaw.Bytes(),
		trace.WithTimestamp(received),
	)
	txHash := txHashRaw.String()
	var addEvent *event.Event
	var evictedEvents []event.Event
	// A client takes an error for the answer to its transaction, so its
	// submission waits for a moving ledger to settle. Other callers get
	// ErrPendingStateMoved at once; peer relay retries it itself.
	clientWait := waitsForRoom(ctx)
	var retryDeadline time.Time
	if clientWait {
		retryDeadline = time.Now().Add(clientSettleWait)
	}
	// Each attempt validates against the pool's state overlay. When the ledger
	// has moved since that overlay's transactions were validated, some may
	// already be in the ledger, so the pool is rebuilt and the attempt repeats.
	var settled <-chan struct{}
	for reconciles := 0; ; {
		var seen *utxoOverlay
		var attemptedAt time.Time
		if admission != nil {
			attemptedAt = time.Now()
			admission.BeginValidationAttempt()
			validationVerdict.Reset()
		}
		addEvent, evictedEvents, seen, err = m.addTransactionAttempt(
			ctx, txType, txBytes, tmpTx, txHash,
		)
		if admission != nil {
			validationOutcome := admissionOutcome(err, false, validationVerdict)
			if err == nil {
				validationOutcome = "completed"
			}
			admission.EndValidationAttempt(attemptedAt, validationOutcome)
		}
		if full, ok := errors.AsType[*MempoolFullError](err); ok && clientWait {
			// The validation slot is given up while waiting, so a client
			// waiting for room never holds back validation of others.
			release()
			if err = m.waitForRoom(ctx, full, txHash); err != nil {
				release = func() {}
				return err
			}
			release, err = m.waitSubmissionSlot(ctx, slots)
			if err != nil {
				release = func() {}
				return err
			}
			tmpTx, txType, txBytes, invalid, err = m.prepareSubmittedTx(
				ctx, decodedTx, decodedType, decodedBytes,
			)
			if err != nil {
				invalidSubmission = invalid
				return err
			}
			// Room is freed when a block confirms transactions, which can
			// be before the ledger has applied that block, so the woken
			// submission gets a full settle wait of its own.
			retryDeadline = time.Now().Add(clientSettleWait)
			reconciles = 0
			continue
		}
		if !errors.Is(err, ErrPendingStateMoved) {
			break
		}
		if admissionRetryExpired(retryDeadline) {
			return err
		}
		if reconciles == maxAdmissionReconciles {
			err = fmt.Errorf("validate transaction: %w", ErrPendingStateMoved)
		} else {
			// Obtained before the rebuild, so a ledger publication that the
			// rebuilt pool does not cover closes it and cannot be missed.
			settled = m.txValidationSettledChan()
			err = m.reconcileOverlay(ctx, seen, retryDeadline)
			if err == nil {
				if admissionRetryExpired(retryDeadline) {
					return ErrPendingStateMoved
				}
				reconciles++
				continue
			}
			if !errors.Is(err, errValidationSnapshotChanged) &&
				!isValidationSuperseded(err) {
				return fmt.Errorf("reconcile pending transactions: %w", err)
			}
			err = fmt.Errorf(
				"reconcile pending transactions: %w: %w",
				ErrPendingStateMoved, err,
			)
		}
		err = m.waitLedgerSettled(ctx, settled, retryDeadline, err)
		if err != nil {
			return err
		}
		reconciles = 0
	}
	if err != nil {
		return err
	}
	// MEM-03: Publish events outside all locks
	if m.eventBus != nil {
		for _, evt := range evictedEvents {
			m.eventBus.Publish(RemoveTransactionEventType, evt)
		}
		if addEvent != nil {
			m.eventBus.Publish(AddTransactionEventType, *addEvent)
		}
	}
	return nil
}

// prepareSubmittedTx brings a decoded submission into the ledger's current era
// and checks the limits judged in that era. It returns the transaction, era
// and bytes to admit, and whether an error is a verdict on the transaction.
func (m *Mempool) prepareSubmittedTx(
	ctx context.Context,
	tx gledger.Transaction,
	txType uint,
	txBytes []byte,
) (gledger.Transaction, uint, []byte, bool, error) {
	var err error
	if translator, ok := m.validator.(SubmittedTxTranslator); ok {
		originalHash := tx.Hash()
		originalType := txType
		tx, err = translator.TranslateSubmittedTx(tx)
		if err != nil && isAPISubmission(ctx) {
			// txType is our decoder's guess, which tries the newest eras
			// first. A ledger before that era judges the bytes in its own.
			if older, ok := safedecode.InLedgerEra(err, txBytes); ok {
				tx, err = older, nil
			}
		}
		if err != nil {
			var eraError interface{ SubmissionEra() uint }
			invalid := errors.As(err, &eraError)
			if _, ok := errors.AsType[*gledger.EraMismatch](err); ok {
				invalid = true
			}
			return nil, 0, nil, invalid, fmt.Errorf(
				"translate transaction: %w", err,
			)
		}
		if tx == nil {
			return nil, 0, nil, false, errors.New(
				"translate transaction: translator returned nil",
			)
		}
		if tx.Type() < 0 {
			return nil, 0, nil, false, fmt.Errorf(
				"translate transaction: invalid transaction type %d",
				tx.Type(),
			)
		}
		if tx.Hash() != originalHash {
			return nil, 0, nil, false, errors.New(
				"translate transaction: transaction ID changed",
			)
		}
		txType = uint(tx.Type()) // #nosec G115 -- checked non-negative above
		txBytes = tx.Cbor()
		if len(txBytes) == 0 {
			return nil, 0, nil, false, errors.New(
				"translate transaction: empty transaction encoding",
			)
		}
		if txType != originalType {
			if err := m.rejectOversizedTx(txType, txBytes); err != nil {
				return nil, 0, nil, true,
					&submittedTxValidationError{era: txType, err: err}
			}
		}
	}
	if checker, ok := m.validator.(TxExUnitsLimitChecker); ok {
		if err := guardValidation(func() error {
			return checker.CheckTxExUnits(txType, tx)
		}); err != nil {
			return nil, 0, nil, true, fmt.Errorf(
				"validate transaction: %w",
				&submittedTxValidationError{era: txType, err: err},
			)
		}
	}
	return tx, txType, txBytes, false, nil
}

// waitForRoom waits until the pool has room for the transaction full refused,
// or holds txHash, which another submission of it admitted, bounded only by
// ctx and the pool's lifetime. A transaction larger than the
// whole admission capacity can never fit, so full is returned at once:
// cardano-node relies on the ledger's MaxTxSize to keep such a transaction
// out, and would otherwise wait on it forever.
func (m *Mempool) waitForRoom(
	ctx context.Context,
	full *MempoolFullError,
	txHash string,
) error {
	need := int64(full.TxSize)
	if need > m.MaxAdmissionHeadroomBytes() {
		return full
	}
	if m.waitForHeadroomOrTx(need, txHash, ctx.Done()) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("wait for mempool room: %w", err)
	}
	m.RLock()
	stopped := m.stopped
	m.RUnlock()
	if stopped {
		return ErrMempoolStopped
	}
	// The capacity shrank below the transaction while it waited.
	return full
}

func admissionRetryExpired(deadline time.Time) bool {
	return !deadline.IsZero() && time.Until(deadline) <= 0
}

// waitLedgerSettled waits for the ledger publication that closes settled.
// Only submissions that need to wait allocate a timer.
func (m *Mempool) waitLedgerSettled(
	ctx context.Context,
	settled <-chan struct{},
	deadline time.Time,
	moved error,
) error {
	if settled == nil || deadline.IsZero() {
		return moved
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return moved
	}
	select {
	case <-settled:
		// The publication and the end of the wait can race.
		if admissionRetryExpired(deadline) {
			return moved
		}
		select {
		case <-m.done:
			return ErrMempoolStopped
		default:
			return ctx.Err()
		}
	case <-time.After(remaining):
		return moved
	case <-ctx.Done():
		return ctx.Err()
	case <-m.done:
		return ErrMempoolStopped
	}
}

// waitSubmissionSlot reserves a validation slot from slots. Submissions wait
// for a slot rather than being refused. The wait ends when ctx is done or the
// mempool stops.
func (m *Mempool) waitSubmissionSlot(
	ctx context.Context,
	slots chan struct{},
) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case slots <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-slots }) }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.done:
		return nil, ErrMempoolStopped
	}
}

// maxRefScriptSizePerTx returns the per-transaction reference-script limit
// the validator reports for txType, for an era measured in reference-script
// bytes.
func (m *Mempool) maxRefScriptSizePerTx(txType uint) (uint64, bool) {
	if !measuresReferenceScripts(txType) {
		return 0, false
	}
	provider, ok := m.validator.(TxRefScriptsSizeLimitProvider)
	if !ok {
		return 0, false
	}
	return provider.MaxRefScriptSizePerTx(txType)
}

// rejectOversizedTx applies the ledger's MaxTxSize rule to the raw submission
// before the ledger transaction is constructed or any lock or rule work. The
// size is common.TxSize's measure, so an early rejection implies the ledger
// rule would reject it too; the ledger rule stays authoritative for everything
// this lets through.
func (m *Mempool) rejectOversizedTx(txType uint, txBytes []byte) error {
	provider, ok := m.validator.(TxSizeLimitProvider)
	if !ok {
		return nil
	}
	maxSize, known := provider.MaxTxSize(txType)
	return oversizedTxError(txType, maxSize, known, txBytes)
}

// CheckSubmittedTxSize refuses submitted transaction bytes whose ledger size
// exceeds MaxTxSize, without decoding them, so an API can refuse an oversized
// submission before its own decode. The bytes are measured as a transaction
// of the current era: a submission from an earlier era is translated by
// decoding the same bytes as the current era, so the ledger measures every
// admissible submission that way.
func (m *Mempool) CheckSubmittedTxSize(txBytes []byte) error {
	provider, ok := m.validator.(CurrentTxSizeLimitProvider)
	if !ok {
		return nil
	}
	txType, maxSize, known := provider.CurrentTxSizeLimit()
	return oversizedTxError(txType, maxSize, known, txBytes)
}

// oversizedTxError returns the ledger's MaxTxSize error when txBytes, measured
// as a transaction of txType, exceed a known maxSize.
func oversizedTxError(
	txType uint,
	maxSize uint,
	known bool,
	txBytes []byte,
) error {
	if !known {
		return nil
	}
	size := rawTxSize(txType, txBytes)
	if size <= maxSize {
		return nil
	}
	return fmt.Errorf(
		"validate transaction: %w",
		shelley.MaxTxSizeUtxoError{TxSize: size, MaxTxSize: maxSize},
	)
}

// rawTxSize is the ledger transaction-size measure computed directly from the
// submitted bytes.
func rawTxSize(txType uint, txBytes []byte) uint {
	size := txsize.FromCBOR(txType, txBytes)
	return uint(size) // #nosec G115 -- size is bounded by len(txBytes)
}

// addTransactionAttempt validates and admits one transaction. On
// ErrPendingStateMoved it also returns the overlay it validated against.
func (m *Mempool) addTransactionAttempt(
	ctx context.Context,
	txType uint,
	txBytes []byte,
	tmpTx gledger.Transaction,
	txHash string,
) (*event.Event, []event.Event, *utxoOverlay, error) {
	observations := newMutationObservations()
	defer emitCollectedMutations(ctx, observations)
	var addEvent *event.Event
	var evictedEvents []event.Event
	var seen *utxoOverlay
	m.refreshCapacity()
	outputAddrs := outputAddresses(tmpTx)
	err := m.withResolvingTxValidationSession(ctx, func(
		validate func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
		resolve func([]models.UtxoId) ([]models.Utxo, error),
		isApplied func([]byte) (bool, error),
	) error {
		// Serialize mutations without blocking snapshot readers during ledger
		// validation. This gate also guarantees the overlay used for validation
		// remains current until the transaction is committed.
		m.mutationMutex.Lock()
		defer m.mutationMutex.Unlock()
		// The gate cannot be waited on with a context, so a caller cancelled
		// while queued discovers it here, before any validation work.
		if err := ctx.Err(); err != nil {
			return err
		}

		read, err := m.readAdmission(ctx, txHash, txBytes, tmpTx)
		if err != nil {
			return err
		}

		// If the pool already holds the transaction, then the read only
		// refreshed its last-seen time, so that a resubmission is not
		// validated again.
		if read.duplicate {
			m.logger.Debug(
				"updated last seen for transaction",
				"component", "mempool",
				"tx_hash", txHash,
			)

			return nil
		}

		seen = read.seen
		validConsumed := read.consumed
		validCreated := read.created
		validAccounts := read.accounts
		needsEviction := read.needsEviction
		targetBytes := read.targetBytes
		outputBytes := read.outputBytes
		txSize := read.txSize

		// The reference mempool takes a transaction's measures before it
		// applies the ledger rules, so a transaction over the
		// reference-script limit is refused with that failure alone. The
		// measure reads the same session snapshot and overlay the verdict
		// below uses, so it is taken once and kept for admission.
		var resolved map[utxoref.Key]lcommon.TransactionOutput
		var measures txMeasures
		measured := false
		if limit, ok := m.maxRefScriptSizePerTx(txType); ok {
			resolved, measures, err = measureAdmission(
				tmpTx, txType, validConsumed, validCreated, resolve,
			)
			if err != nil {
				return err
			}
			measured = true
			if measures.referenceScriptsBytes > limit {
				return fmt.Errorf(
					"validate transaction: %w",
					&submittedTxValidationError{
						era: txType,
						err: lcommon.RefScriptSizePerTxTooLargeError{
							TxSize:  measures.referenceScriptsBytes,
							MaxSize: limit,
						},
					},
				)
			}
		}

		// The mutation gate keeps this overlay snapshot stable while the
		// potentially expensive ledger validation runs without the pool locks.
		// The guard sits inside the session as well as around it, so that a
		// session that recovers panics itself cannot report a validation
		// panic as its own failure.
		validateErr := guardValidation(func() error {
			return validate(
				tmpTx,
				validConsumed,
				validCreated,
				validAccounts,
			)
		})
		// Checked before the verdict: a base that already contains some of
		// the pending transactions yields a wrong verdict either way.
		if validAccounts.Moved() || !stillCurrent() {
			return ErrPendingStateMoved
		}
		if validateErr != nil {
			if isPeerSubmission(ctx) && isApplied != nil {
				applied, appliedErr := isApplied(tmpTx.Hash().Bytes())
				if appliedErr != nil {
					return fmt.Errorf(
						"%w: check applied transaction: %w",
						ErrAppliedLookup,
						appliedErr,
					)
				}
				if applied {
					return fmt.Errorf(
						"%w: %s",
						ErrTransactionAlreadyApplied,
						txHash,
					)
				}
			}
			return fmt.Errorf(
				"validate transaction: %w",
				&submittedTxValidationError{era: txType, err: validateErr},
			)
		}

		// Resolved under the gate and in the same session, so the lookup
		// reads the snapshot the verdict was reached on and the overlay that
		// verdict used.
		if !measured {
			resolved, measures, err = measureAdmission(
				tmpTx, txType, validConsumed, validCreated, resolve,
			)
			if err != nil {
				return err
			}
		}
		addresses := mergeAddresses(
			outputAddrs,
			inputAddresses(tmpTx, validCreated, resolved),
		)

		// The transaction's effects are read before the commit, so that a
		// panic in its reads happens before the commit evicts or reserves
		// anything: a recovered panic then leaves no input reserved and no
		// transaction evicted for an admission that never happened.
		txCbor := slices.Clone(txBytes)
		at, changesState := newAppliedTx(txHash, txType, tmpTx, txCbor)
		var selection *feeDensityMetadata
		if m.config.Selection == SelectionFeeDensity &&
			tmpTx.Type() == int(txType) && bytes.Equal(tmpTx.Cbor(), txCbor) {
			selection = newFeeDensityMetadata(tmpTx)
		}

		committed, err := commitIfCurrent(func() error {
			m.Lock()
			m.consumersMutex.Lock()
			defer func() {
				m.consumersMutex.Unlock()
				m.Unlock()
			}()
			if m.syncedTipStaleLocked() {
				return ErrPendingStateMoved
			}
			if needsEviction {
				evictedEvents = m.evictOldestLocked(targetBytes, observations)
			}
			m.overlay.addApplied(at, changesState)
			added := cloneAppliedTx(m.overlay.applied[len(m.overlay.applied)-1])
			if m.dag != nil {
				applied := m.overlay.applied[len(m.overlay.applied)-1]
				m.dag.add(applied)
			}
			tx := &MempoolTransaction{
				Hash:                  txHash,
				Type:                  txType,
				Cbor:                  txCbor,
				LastSeen:              time.Now(),
				ExUnitsMemory:         measures.exUnitsMemory,
				ExUnitsSteps:          measures.exUnitsSteps,
				ReferenceScriptsBytes: measures.referenceScriptsBytes,
				outputBytes:           outputBytes,
				addresses:             addresses,
				Seq:                   m.nextSeq,
				selection:             selection,
			}
			m.nextSeq++
			if len(m.transactions) == 0 && m.held == nil &&
				m.noteSyncedTipLocked() {
				m.notifySnapshotChanged()
			}
			m.transactions = append(m.transactions, tx)
			m.txByHash[txHash] = tx
			m.addresses.add(tx)
			m.currentSizeBytes += txSize
			m.transactionCborBytes += int64(len(txCbor))
			m.notifyHeadroomChangedLocked()
			m.logger.Debug(
				"added transaction",
				"component", "mempool",
				"tx_hash", txHash,
			)
			m.metrics.txsProcessedNum.Inc()
			m.metrics.txsInMempool.Inc()
			m.metrics.mempoolBytes.Add(float64(txSize))
			m.recordMutationLocked(mempoolMutation{added: &added, addedTx: tx})
			if tracing.Complete() {
				m.captureMutationLocked(
					"admitted",
					[]string{txHash},
					observations,
				)
			}
			tracing.AdmissionEffect(
				ctx,
				"admitted",
				txHash,
				m.observationID,
				m.observationSeq,
			)
			if m.eventBus != nil {
				evt := event.NewEvent(
					AddTransactionEventType,
					AddTransactionEvent{
						Hash: txHash,
						Type: txType,
						Body: slices.Clone(txBytes),
						Seq:  tx.Seq,
					},
				)
				addEvent = &evt
			}
			return nil
		})
		if err != nil {
			return err
		}
		if !committed {
			return ErrPendingStateMoved
		}
		return nil
	})
	if isValidationSuperseded(err) {
		// The session could not open because the ledger moved; a rebuilt
		// pool on the settled ledger can admit the transaction.
		err = fmt.Errorf("%w: %w", ErrPendingStateMoved, err)
	}
	return addEvent, evictedEvents, seen, err
}

// readAdmission reads what an admission validates against: whether the pool
// already holds the transaction, whether it fits, and the pending state less
// any transactions it evicts. It holds the pool lock for its whole body and
// releases it by defer, so that a panic raised while reading the transaction's
// outputs, which its caller recovers, leaves the pool free.
func (m *Mempool) readAdmission(
	ctx context.Context,
	txHash string,
	txBytes []byte,
	tmpTx gledger.Transaction,
) (admissionRead, error) {
	m.Lock()
	defer m.Unlock()

	if m.stopped {
		return admissionRead{}, ErrMempoolStopped
	}

	existingTx := m.getTransaction(txHash)
	if existingTx != nil {
		existingTx.LastSeen = time.Now()
		tracing.AdmissionEffect(
			ctx,
			"duplicate",
			txHash,
			m.observationID,
			0,
		)

		return admissionRead{duplicate: true}, nil
	}

	outputBytes := producedOutputBytes(tmpTx.Produced())
	txSize := int64(len(txBytes)) + outputBytes
	newSize := m.currentSizeBytes + txSize
	rejectionThreshold := m.admissionLimitBytes()
	if newSize > rejectionThreshold {
		return admissionRead{}, &MempoolFullError{
			CurrentSize: int(m.currentSizeBytes),
			TxSize:      int(txSize),
			Capacity:    m.capacity.Load(),
		}
	}

	// Settled outputs are read before the ledger, so those of a block
	// this session's ledger holds would shadow a later spend of them.
	m.releaseAppliedSettledLocked()

	evictionThreshold := int64(
		float64(m.capacity.Load()) * m.evictionWatermark,
	)

	// If the transaction takes the pool past its eviction watermark, then it
	// is validated against the pool less the oldest transactions the commit
	// evicts, so that it may spend none of their outputs.
	if m.dag == nil && m.evictionWatermark > 0 &&
		newSize > evictionThreshold {
		targetBytes := max(int64(0), evictionThreshold-txSize)
		evictedHashes := m.oldestOverTarget(targetBytes)

		consumed, created, accounts := m.overlay.simulateRemoveBatch(
			evictedHashes,
		)

		return admissionRead{
			seen:          m.overlay,
			consumed:      consumed,
			created:       created,
			accounts:      accounts,
			needsEviction: true,
			targetBytes:   targetBytes,
			outputBytes:   outputBytes,
			txSize:        txSize,
		}, nil
	}

	return admissionRead{
		seen:        m.overlay,
		consumed:    m.overlay.consumed,
		created:     m.overlay.created,
		accounts:    m.overlay.accounts,
		outputBytes: outputBytes,
		txSize:      txSize,
	}, nil
}

// oldestOverTarget returns the hashes of the oldest transactions whose
// removal brings the pool down to targetBytes. The caller holds the pool
// lock.
func (m *Mempool) oldestOverTarget(targetBytes int64) map[string]struct{} {
	evictedHashes := make(map[string]struct{})

	var evictedBytes int64
	for i := 0; i < len(m.transactions) &&
		m.currentSizeBytes-evictedBytes > targetBytes; i++ {
		evictedBytes += m.transactions[i].retainedBytes()
		evictedHashes[m.transactions[i].Hash] = struct{}{}
	}

	return evictedHashes
}

func (m *Mempool) GetTransaction(txHash string) (MempoolTransaction, bool) {
	m.RLock()
	defer m.RUnlock()
	ret := m.getTransaction(txHash)
	if ret == nil {
		return MempoolTransaction{}, false
	}
	return *cloneMempoolTransaction(ret), true
}

// HasTransaction reports whether the pool holds the transaction. Unlike
// GetTransaction it does not clone the transaction bytes.
func (m *Mempool) HasTransaction(txHash string) bool {
	m.RLock()
	defer m.RUnlock()
	return m.getTransaction(txHash) != nil
}

// PendingOutput returns the output txId#index produced by a pool
// transaction, or by a confirmed one whose block the ledger has not applied
// yet. The output is returned even when another pool transaction spends it.
func (m *Mempool) PendingOutput(
	txId lcommon.Blake2b256,
	index uint32,
) (lcommon.TransactionOutput, bool) {
	m.RLock()
	defer m.RUnlock()
	if m.overlay == nil {
		return nil, false
	}
	utxo, ok := m.overlay.created[utxoref.Key{TxId: txId, Index: index}]
	if !ok || utxo.Output == nil {
		return nil, false
	}
	return utxo.Output, true
}

func (m *Mempool) Transactions() []MempoolTransaction {
	ret, _ := m.TransactionsBounded(0, 0)
	return ret
}

// TransactionsBounded returns a snapshot of at most maxItems transactions
// whose combined CBOR size stays within maxBytes, in the same order as
// Transactions, together with the total number of transactions in the pool.
// A bound of zero or less is not applied. The first transaction is always
// returned when the pool is non-empty, so a byte bound smaller than one
// transaction cannot yield an empty snapshot of a non-empty pool.
//
// A bounded read walks and copies only the prefix it returns, headers and
// CBOR alike, so its cost follows the size of the result rather than the
// size of the pool.
func (m *Mempool) TransactionsBounded(
	maxItems int,
	maxBytes int64,
) ([]MempoolTransaction, int) {
	read := m.readBounded(maxItems, maxBytes)
	ret, total, dagErr := read.items, read.total, read.dagErr
	if dagErr != nil {
		m.logger.Error(
			"falling back to admission order for mempool snapshot",
			"component", "mempool",
			"error", dagErr,
		)
	}

	// Transaction CBOR is immutable after admission. Copy the slice headers
	// under the state lock, then clone the bytes after releasing it so forging
	// and relay snapshots do not hold up the final revalidation swap in
	// proportion to total transaction bytes.
	for i := range ret {
		ret[i].Cbor = slices.Clone(ret[i].Cbor)
	}
	return ret, total
}

// TransactionHashes returns the hashes of at most maxItems transactions, in
// the same order as Transactions, together with the total number of
// transactions in the pool. A bound of zero or less is not applied.
//
// It reads only the identifiers, so it never clones transaction CBOR and its
// cost follows the size of the result rather than the size of the pool.
func (m *Mempool) TransactionHashes(maxItems int) ([]string, int) {
	read := m.readHashes(maxItems)
	if read.dagErr != nil {
		m.logger.Error(
			"falling back to admission order for mempool hash listing",
			"component", "mempool",
			"error", read.dagErr,
		)
	}

	return read.items, read.total
}

// readBounded copies the slice headers of the prefix TransactionsBounded
// returns. It holds the read lock for its whole body, so that a panic in the
// walk releases it.
func (m *Mempool) readBounded(
	maxItems int,
	maxBytes int64,
) listing[MempoolTransaction] {
	m.RLock()
	defer m.RUnlock()

	total := len(m.transactions)
	var ret []MempoolTransaction
	var dagErr error
	if m.dag != nil {
		ret, dagErr = m.dagSnapshotLocked(maxItems, maxBytes)
	}

	// If the pool has no DAG or its walk failed, then read in admission
	// order, so that the caller still gets a bounded snapshot.
	if m.dag == nil || dagErr != nil {
		ret = boundedSnapshot(
			slices.Values(m.transactions),
			len(m.transactions),
			maxItems,
			maxBytes,
		)
	}

	return listing[MempoolTransaction]{
		items:  ret,
		total:  total,
		dagErr: dagErr,
	}
}

// readHashes reads the hashes TransactionHashes returns. It holds the read
// lock for its whole body, so that a panic in the walk releases it.
func (m *Mempool) readHashes(maxItems int) listing[string] {
	m.RLock()
	defer m.RUnlock()

	total := len(m.transactions)
	var ret []string
	var dagErr error
	if m.dag != nil {
		ret, dagErr = m.dagHashesLocked(maxItems)
	}

	// If the pool has no DAG or its walk failed, then read in admission
	// order, so that the caller still gets the hashes.
	if m.dag == nil || dagErr != nil {
		n := total
		if maxItems > 0 && maxItems < n {
			n = maxItems
		}

		ret = make([]string, n)
		for i := range ret {
			ret[i] = m.transactions[i].Hash
		}
	}

	return listing[string]{
		items:  ret,
		total:  total,
		dagErr: dagErr,
	}
}

// dagHashesLocked is dagSnapshotLocked for identifiers only. It walks the
// same prefix as dagSnapshotLocked with an item bound alone, so the two agree
// on every transaction and on when to fall back. The caller must hold the
// state lock.
func (m *Mempool) dagHashesLocked(maxItems int) ([]string, error) {
	order, err := m.dagPrefixLocked(maxItems)
	if err != nil {
		return nil, err
	}
	for _, hash := range order {
		if m.txByHash[hash] == nil {
			return nil, dagUnresolvableError(hash)
		}
	}
	return slices.Clone(order), nil
}

// dagSnapshotLocked returns the bounded snapshot in the DAG's topological
// order. It reads the cached order in place, so the caller must hold the
// state lock. Every hash the walk reaches must resolve; a bounded walk stops
// at its prefix, so an unresolvable hash past it does not fail the read.
func (m *Mempool) dagSnapshotLocked(
	maxItems int,
	maxBytes int64,
) ([]MempoolTransaction, error) {
	order, err := m.dagPrefixLocked(maxItems)
	if err != nil {
		return nil, err
	}
	var missing string
	inOrder := func(yield func(*MempoolTransaction) bool) {
		for _, hash := range order {
			tx := m.txByHash[hash]
			if tx == nil {
				missing = hash
				return
			}
			if !yield(tx) {
				return
			}
		}
	}
	ret := boundedSnapshot(inOrder, len(order), maxItems, maxBytes)
	if missing != "" {
		return nil, dagUnresolvableError(missing)
	}
	return ret, nil
}

// dagPrefixLocked returns the DAG's topological order cut to its first
// maxItems hashes when maxItems is positive, after checking that the DAG and
// the transaction index agree on the pool size. Cutting before the walk
// matters: an iterator resolves a hash before its consumer can stop on the
// item bound, so walking the whole order would reach one hash past the
// prefix. The result aliases the DAG's cached order; the caller must hold the
// state lock and must not retain or modify it.
func (m *Mempool) dagPrefixLocked(maxItems int) ([]string, error) {
	order, err := m.dag.topologicalOrder()
	if err != nil {
		return nil, err
	}
	if len(order) != len(m.transactions) {
		return nil, fmt.Errorf(
			"DAG transaction index inconsistent: %d of %d transactions ordered",
			len(order),
			len(m.transactions),
		)
	}
	if maxItems > 0 && maxItems < len(order) {
		order = order[:maxItems]
	}
	return order, nil
}

func dagUnresolvableError(hash string) error {
	return fmt.Errorf(
		"DAG transaction index inconsistent: ordered transaction %s is not in the pool",
		hash,
	)
}

// boundedSnapshot copies the longest prefix of txs within both bounds into a
// slice sized for that prefix. With no bound it copies txs in one pass using
// size as the capacity hint. With a bound it walks the prefix twice, once to
// size the result and once to copy it, so it never allocates for or visits
// transactions past the prefix.
func boundedSnapshot(
	txs iter.Seq[*MempoolTransaction],
	size int,
	maxItems int,
	maxBytes int64,
) []MempoolTransaction {
	if maxItems <= 0 && maxBytes <= 0 {
		ret := make([]MempoolTransaction, 0, size)
		for tx := range txs {
			ret = append(ret, *tx)
		}
		return ret
	}
	n := 0
	var used int64
	for tx := range txs {
		if maxItems > 0 && n >= maxItems {
			break
		}
		txSize := int64(len(tx.Cbor))
		if maxBytes > 0 && n > 0 && used+txSize > maxBytes {
			break
		}
		used += txSize
		n++
	}
	ret := make([]MempoolTransaction, 0, n)
	for tx := range txs {
		if len(ret) == n {
			break
		}
		ret = append(ret, *tx)
	}
	return ret
}

func (m *Mempool) AdmissionHeadroomBytes() int64 {
	m.refreshCapacity()
	m.RLock()
	defer m.RUnlock()
	return m.admissionHeadroomBytesLocked()
}

func (m *Mempool) MaxAdmissionHeadroomBytes() int64 {
	m.refreshCapacity()
	m.RLock()
	defer m.RUnlock()
	return m.maxAdmissionHeadroomBytesLocked()
}

func (m *Mempool) admissionHeadroomBytesLocked() int64 {
	headroom := m.maxAdmissionHeadroomBytesLocked() - m.currentSizeBytes
	if headroom < 0 {
		return 0
	}
	return headroom
}

func (m *Mempool) maxAdmissionHeadroomBytesLocked() int64 {
	return m.admissionLimitBytes()
}

// waitForAdmissionHeadroom blocks until the requested admission budget is
// available or the pool/connection stops. The state check and channel capture
// happen under the same read lock, so a concurrent removal cannot be missed.
func (m *Mempool) waitForAdmissionHeadroom(
	minBytes int64,
	done <-chan struct{},
) bool {
	return m.waitForHeadroomOrTx(minBytes, "", done)
}

// waitForHeadroomOrTx is waitForAdmissionHeadroom that also ends, reporting
// true, once the pool holds txHash, when txHash is not empty. Membership is
// read under the same lock as the headroom: the submission that admits the
// transaction takes room without announcing it, so a waiter that missed it
// would wait for the next removal.
func (m *Mempool) waitForHeadroomOrTx(
	minBytes int64,
	txHash string,
	done <-chan struct{},
) bool {
	if minBytes < 0 || minBytes > m.MaxAdmissionHeadroomBytes() {
		return false
	}
	if minBytes == 0 {
		return true
	}
	for {
		m.refreshCapacity()
		m.RLock()
		if m.stopped {
			m.RUnlock()
			return false
		}
		if m.admissionHeadroomBytesLocked() >= minBytes ||
			(txHash != "" && m.txByHash[txHash] != nil) {
			m.RUnlock()
			return true
		}
		changed := m.headroomChanged
		m.RUnlock()
		if changed == nil {
			return false
		}
		select {
		case <-changed:
		case <-m.done:
			return false
		case <-done:
			return false
		}
	}
}

// cloneMempoolTransaction returns a deep copy that does not share mutable CBOR
// storage with the source transaction.
func cloneMempoolTransaction(tx *MempoolTransaction) *MempoolTransaction {
	if tx == nil {
		return nil
	}
	ret := *tx
	ret.Cbor = slices.Clone(tx.Cbor)
	return &ret
}

// CapacityBytes returns the maximum mempool size in bytes currently in force.
func (m *Mempool) CapacityBytes() int64 {
	m.refreshCapacity()
	return m.capacity.Load()
}

// refreshCapacity asks CapacityFunc for the capacity in force and, when it
// grew, wakes the admission waiters: no removal announces the headroom a
// larger capacity opens. A capacity that shrinks evicts nothing; the pool
// refuses admissions until its contents drain below the new capacity. It must
// be called without the pool lock held.
//
// Only one call reads CapacityFunc at a time, so results land in order. A
// call that finds a read in progress returns at once and its caller uses the
// capacity last read: the function may wait on ledger and database reads,
// and admission, eviction and cleanup must not queue behind one that stalls.
func (m *Mempool) refreshCapacity() {
	if m.config.CapacityFunc == nil {
		return
	}

	change, ok := m.swapCapacity()
	if !ok {
		return
	}

	previous, next := change.previous, change.next
	if next == previous {
		return
	}
	m.logger.Info(
		"mempool capacity changed",
		"component", "mempool",
		"previous_bytes", previous,
		"capacity_bytes", next,
	)
	if next > previous {
		m.Lock()
		m.notifyHeadroomChangedLocked()
		m.Unlock()
	}
}

// swapCapacity reads CapacityFunc and stores a positive result as the
// capacity in force. It reports false, and stores nothing, when another read
// is in progress or the result is not positive. It holds capacityMu for its
// whole body, so that a panic in CapacityFunc releases it.
func (m *Mempool) swapCapacity() (capacityChange, bool) {
	if !m.capacityMu.TryLock() {
		return capacityChange{}, false
	}
	defer m.capacityMu.Unlock()

	next := m.config.CapacityFunc()
	if next <= 0 {
		return capacityChange{}, false
	}

	return capacityChange{
		previous: m.capacity.Swap(next),
		next:     next,
	}, true
}

// SizeBytes returns the bytes currently retained by pending transactions.
func (m *Mempool) SizeBytes() int64 {
	m.RLock()
	defer m.RUnlock()
	return m.currentSizeBytes
}

func (m *Mempool) admissionLimitBytes() int64 {
	return int64(
		float64(m.capacity.Load()) * m.rejectionWatermark,
	)
}

// notifyHeadroomChangedLocked wakes admission waiters after a size or lifecycle
// transition. The caller must hold the mempool write lock.
func (m *Mempool) notifyHeadroomChangedLocked() {
	if m.headroomChanged == nil {
		return
	}
	close(m.headroomChanged)
	m.headroomChanged = make(chan struct{})
}

func (m *Mempool) getTransaction(txHash string) *MempoolTransaction {
	return m.txByHash[txHash]
}

func (m *Mempool) RemoveTransaction(txHash string) {
	var observations []mutationObservation
	defer func() { emitMutationObservations(context.Background(), observations) }()

	events := m.removeByHash(txHash, &observations)

	// MEM-03: Publish events outside the lock
	if m.eventBus != nil {
		for _, evt := range events {
			m.eventBus.Publish(RemoveTransactionEventType, evt)
		}
	}
}

// removeByHash removes txHash and its descendants from the pool under
// mutationMutex, the pool lock and consumersMutex, and returns the removal
// events to publish. The locks are released by defer, so that a panic its
// caller recovers leaves them free.
func (m *Mempool) removeByHash(
	txHash string,
	observations *[]mutationObservation,
) []event.Event {
	m.mutationMutex.Lock()
	defer m.mutationMutex.Unlock()
	m.Lock()
	defer m.Unlock()
	m.consumersMutex.Lock()
	defer m.consumersMutex.Unlock()

	var events []event.Event
	toRemove := map[string]struct{}{txHash: {}}
	var pruned []string
	if m.dag != nil {
		toRemove = m.dag.descendants(toRemove)
		for hash := range toRemove {
			if hash != txHash {
				pruned = append(pruned, hash)
			}
		}
		m.overlay.removeByHashes(toRemove)
		m.dag.remove(toRemove)
	} else {
		// Remove from overlay with descendant pruning.
		pruned = m.overlay.removeBatchWithDescendants(toRemove)
		for _, h := range pruned {
			toRemove[h] = struct{}{}
		}
	}
	// Remove all from transactions list (backward for safe index handling)
	var removed bool
	for i, v := range slices.Backward(m.transactions) {
		if _, ok := toRemove[v.Hash]; ok {
			cause := "manual"
			if v.Hash != txHash {
				cause = "invalidated_descendant"
			}
			evt := m.removeTransactionByIndexLocked(i, cause, observations)
			removed = true
			if evt != nil {
				events = append(events, *evt)
			}
		}
	}
	if removed {
		m.recordMutationLocked(mempoolMutation{removed: maps.Clone(toRemove)})
		if len(pruned) > 0 {
			m.logger.Debug(
				"pruned orphaned descendant transactions",
				"component", "mempool",
				"primary_tx_hash", txHash,
				"pruned_count", len(pruned),
			)
		}
		m.logger.Debug(
			"removed transaction",
			"component", "mempool",
			"tx_hash", txHash,
		)
	}

	return events
}

// RemoveTxsByHash removes a batch of transactions by hash without cascading to
// descendants. Use after a block is confirmed: the block's outputs are on the
// selected chain, so chained pending transactions remain valid and must not be
// evicted. The block is taken to be at the current slot; until the ledger
// applies it, the removed transactions stay settled (see settledTx).
func (m *Mempool) RemoveTxsByHash(hashes []string) {
	var slot uint64
	if m.config.CurrentSlotFunc != nil {
		slot = m.config.CurrentSlotFunc()
	}
	m.removeTxsConfirmedAt(context.Background(), slot, hashes)
}

// RemoveTxsConfirmedAt is RemoveTxsByHash for a confirming block whose slot
// the caller knows, such as a block this node forged. The removed
// transactions stay settled, and the snapshot from before their removal is
// reported, until the ledger applies a block at that slot; the current slot
// can be past the block's, and would hold them until a later block.
func (m *Mempool) RemoveTxsConfirmedAt(slot uint64, hashes []string) {
	m.removeTxsConfirmedAt(context.Background(), slot, hashes)
}

func (m *Mempool) removeTxsConfirmedAt(
	ctx context.Context,
	slot uint64,
	hashes []string,
) {
	if len(hashes) == 0 {
		return
	}
	slots := make(map[string]uint64, len(hashes))
	for _, h := range hashes {
		slots[h] = slot
	}
	m.removeConfirmed(ctx, slots, nil)
}

// appliedTipSlot returns the slot of the ledger's applied tip, and false when
// the validator does not report it.
func (m *Mempool) appliedTipSlot() (uint64, bool) {
	provider, ok := m.validator.(AppliedTipProvider)
	if !ok {
		return 0, false
	}
	return provider.Tip().Point.Slot, true
}

// settledChangeLocked computes the change to the overlay's settled
// transactions for confirming the pool transactions in slots and releasing
// those in unsettle (see utxoOverlay.settledChange). Without an applied tip it
// settles nothing and releases everything. The caller must hold
// mutationMutex and the pool lock.
func (m *Mempool) settledChangeLocked(
	slots map[string]uint64,
	unsettle map[string]struct{},
) ([]settledTx, map[string]struct{}) {
	tipSlot, ok := m.appliedTipSlot()
	if !ok {
		if len(m.overlay.settled) == 0 {
			return nil, nil
		}
		unsettled := make(map[string]struct{}, len(m.overlay.settled))
		for _, st := range m.overlay.settled {
			unsettled[st.at.hash] = struct{}{}
		}
		return nil, unsettled
	}
	sizes := make(map[string]int64, len(slots))
	for hash := range slots {
		if tx, ok := m.txByHash[hash]; ok {
			sizes[hash] = tx.retainedBytes()
		}
	}
	return m.overlay.settledChange(
		slots, sizes, unsettle, tipSlot, time.Now(), m.capacity.Load(),
	)
}

// releaseSettled releases the settled transactions that are no longer needed.
// It reports whether it released outputs of a block the ledger has not
// applied while the pool holds transactions, which only a revalidation can
// judge.
func (m *Mempool) releaseSettled() bool {
	m.mutationMutex.Lock()
	defer m.mutationMutex.Unlock()
	m.Lock()
	defer m.Unlock()
	if m.stopped || len(m.overlay.settled) == 0 {
		return false
	}
	_, unsettled := m.settledChangeLocked(nil, nil)
	if len(unsettled) == 0 {
		return false
	}
	tipSlot, haveTip := m.appliedTipSlot()
	unapplied := make(map[string]struct{}, len(unsettled))
	for _, st := range m.overlay.settled {
		if _, ok := unsettled[st.at.hash]; ok &&
			(!haveTip || st.slot > tipSlot) {
			unapplied[st.at.hash] = struct{}{}
		}
	}
	orphans := m.overlay.releasesSettledUnderPool(unapplied, nil)
	m.overlay.updateSettled(nil, nil, unsettled)
	m.recordMutationLocked(mempoolMutation{unsettled: unsettled})
	return orphans
}

// releaseAppliedSettledLocked releases the settled transactions whose block
// the ledger has applied. Called inside a validation session, the tip it reads
// is at or past the session's, so the overlay keeps no settled outputs that
// the session's ledger holds, and may since have spent: LedgerView.UtxoById
// reads overlay outputs before the ledger. A tip past the session's means the
// session is no longer current, and its verdict is discarded. The caller must
// hold mutationMutex and the pool write lock.
func (m *Mempool) releaseAppliedSettledLocked() {
	if len(m.overlay.settled) == 0 {
		return
	}
	tipSlot, haveTip := m.appliedTipSlot()
	unsettled := make(map[string]struct{})
	for _, st := range m.overlay.settled {
		if !haveTip || st.slot <= tipSlot {
			unsettled[st.at.hash] = struct{}{}
		}
	}
	if len(unsettled) == 0 {
		return
	}
	m.overlay.updateSettled(nil, nil, unsettled)
	m.recordMutationLocked(mempoolMutation{unsettled: unsettled})
}

// unappliedSettled returns the settled transactions in settled, a copy the
// caller owns, whose block the ledger has not applied. A revalidation reads
// it inside its validation session, for the reason releaseAppliedSettledLocked
// gives: settled is copied before the session opens, and the ledger may apply
// the confirming block and a later spend of its outputs in between.
func (m *Mempool) unappliedSettled(settled []settledTx) []settledTx {
	if len(settled) == 0 {
		return settled
	}
	tipSlot, ok := m.appliedTipSlot()
	if !ok {
		return nil
	}
	return slices.DeleteFunc(settled, func(st settledTx) bool {
		return st.slot <= tipSlot
	})
}

// removeConfirmed removes the confirmed transactions in slots without
// cascading to descendants, settles them, and releases the settled
// transactions in unsettle.
func (m *Mempool) removeConfirmed(
	ctx context.Context,
	slots map[string]uint64,
	unsettle map[string]struct{},
) {
	var observations []mutationObservation
	defer func() { emitMutationObservations(ctx, observations) }()
	hashSet := make(map[string]struct{}, len(slots))
	for h := range slots {
		hashSet[h] = struct{}{}
	}
	var events []event.Event
	m.mutationMutex.Lock()
	m.Lock()
	m.consumersMutex.Lock()
	var (
		settled   []settledTx
		unsettled map[string]struct{}
	)
	if !m.stopped {
		settled, unsettled = m.settledChangeLocked(slots, unsettle)
		m.holdSnapshotForConfirmedLocked(slots)
	}
	m.overlay.updateSettled(hashSet, settled, unsettled)
	removedHashes := make(map[string]struct{}, len(hashSet))
	if m.dag != nil {
		m.dag.remove(hashSet)
	}
	for i, v := range slices.Backward(m.transactions) {
		if _, ok := hashSet[v.Hash]; ok {
			removedHashes[v.Hash] = struct{}{}
			evt := m.removeTransactionByIndexLocked(
				i,
				"included",
				&observations,
			)
			if evt != nil {
				events = append(events, *evt)
			}
		}
	}
	if len(removedHashes) > 0 || len(settled) > 0 || len(unsettled) > 0 {
		m.recordMutationLocked(mempoolMutation{
			removed:   removedHashes,
			settled:   settled,
			unsettled: unsettled,
		})
		for hash := range removedHashes {
			m.logger.Info(
				"confirmed transaction",
				"component", "mempool",
				"tx_hash", hash,
			)
		}
	}
	m.consumersMutex.Unlock()
	m.Unlock()
	m.mutationMutex.Unlock()
	if m.eventBus != nil {
		for _, evt := range events {
			m.eventBus.Publish(RemoveTransactionEventType, evt)
		}
	}
}

// removeTransactionByIndexLocked removes a transaction by its
// slice index. The caller must hold both the mempool write lock
// and consumersMutex. Returns the event to publish (if any) --
// the caller must publish it after releasing locks (MEM-03).
func (m *Mempool) removeTransactionByIndexLocked(
	txIdx int,
	cause string,
	observations *[]mutationObservation,
) *event.Event {
	if txIdx >= len(m.transactions) {
		return nil
	}
	tx := m.transactions[txIdx]
	txSize := tx.retainedBytes()
	m.transactions = slices.Delete(
		m.transactions,
		txIdx,
		txIdx+1,
	)
	delete(m.txByHash, tx.Hash)
	m.addresses.remove(tx)
	m.currentSizeBytes -= txSize
	m.transactionCborBytes -= int64(len(tx.Cbor))
	m.notifyHeadroomChangedLocked()
	m.metrics.txsInMempool.Dec()
	m.metrics.mempoolBytes.Sub(float64(txSize))
	if tracing.Complete() {
		m.captureMutationLocked(cause, []string{tx.Hash}, observations)
	}
	// Update consumer indexes to reflect removed TX
	for _, consumer := range m.consumers {
		consumer.nextTxIdxMu.Lock()
		if consumer.nextTxIdx > txIdx {
			consumer.nextTxIdx--
		}
		consumer.nextTxIdxMu.Unlock()
	}
	// Collect event for deferred publishing outside lock
	var evt *event.Event
	if m.eventBus != nil {
		e := event.NewEvent(
			RemoveTransactionEventType,
			RemoveTransactionEvent{
				Hash: tx.Hash,
			},
		)
		evt = &e
	}
	return evt
}

// evictOldestLocked removes transactions from the front of the
// slice (oldest first) until currentSizeBytes is at or below
// targetBytes. The caller must hold both the mempool write
// lock and consumersMutex. Returns events to publish after
// releasing locks (MEM-03).
func (m *Mempool) evictOldestLocked(
	targetBytes int64,
	observations *[]mutationObservation,
) []event.Event {
	if m.dag != nil {
		return nil
	}
	// Calculate how many transactions to evict from the front
	var evicted int
	var evictedBytes int64
	for evicted < len(m.transactions) &&
		m.currentSizeBytes-evictedBytes > targetBytes {
		evictedBytes += m.transactions[evicted].retainedBytes()
		evicted++
	}
	if evicted == 0 {
		return nil
	}

	// Collect hashes of evicted TXs for overlay removal
	evictedHashes := make(map[string]struct{}, evicted)
	for i := range evicted {
		evictedHashes[m.transactions[i].Hash] = struct{}{}
	}
	// Remove from overlay with descendant pruning.
	pruned := m.overlay.removeBatchWithDescendants(evictedHashes)

	// Clean up hash map, update metrics, and collect events
	// for each evicted transaction
	var events []event.Event
	var evictedIDs []string
	var evictedCborBytes int64
	observe := tracing.Complete()
	for i := range evicted {
		tx := m.transactions[i]
		evictedCborBytes += int64(len(tx.Cbor))
		if observe {
			evictedIDs = append(evictedIDs, tx.Hash)
		}
		txSize := tx.retainedBytes()
		delete(m.txByHash, tx.Hash)
		m.addresses.remove(tx)
		m.metrics.txsInMempool.Dec()
		m.metrics.mempoolBytes.Sub(float64(txSize))
		if m.eventBus != nil {
			events = append(events, event.NewEvent(
				RemoveTransactionEventType,
				RemoveTransactionEvent{
					Hash: tx.Hash,
				},
			))
		}
	}

	// Single batch removal from the front of the slice
	m.transactions = slices.Delete(
		m.transactions,
		0,
		evicted,
	)
	m.currentSizeBytes -= evictedBytes
	m.transactionCborBytes -= evictedCborBytes
	m.captureMutationLocked("capacity_evicted", evictedIDs, observations)

	// Adjust all consumer indexes in one pass for front removal
	for _, consumer := range m.consumers {
		consumer.nextTxIdxMu.Lock()
		if consumer.nextTxIdx > evicted {
			consumer.nextTxIdx -= evicted
		} else {
			consumer.nextTxIdx = 0
		}
		consumer.nextTxIdxMu.Unlock()
	}

	// Remove pruned orphaned descendants from transactions list
	if len(pruned) > 0 {
		prunedSet := make(map[string]struct{}, len(pruned))
		for _, h := range pruned {
			prunedSet[h] = struct{}{}
		}
		for i, v := range slices.Backward(m.transactions) {
			if _, ok := prunedSet[v.Hash]; ok {
				evt := m.removeTransactionByIndexLocked(
					i,
					"capacity_invalidated_descendant",
					observations,
				)
				if evt != nil {
					events = append(events, *evt)
				}
			}
		}
		m.logger.Debug(
			"pruned orphaned descendant transactions during eviction",
			"component", "mempool",
			"pruned_count", len(pruned),
		)
	}

	totalEvicted := evicted + len(pruned)
	removedHashes := make(map[string]struct{}, len(evictedHashes)+len(pruned))
	maps.Copy(removedHashes, evictedHashes)
	for _, hash := range pruned {
		removedHashes[hash] = struct{}{}
	}
	m.recordMutationLocked(mempoolMutation{removed: removedHashes})
	m.metrics.txsEvicted.Add(float64(totalEvicted))
	m.logger.Debug(
		"evicted transactions from mempool",
		"component", "mempool",
		"evicted_count", totalEvicted,
		"current_size_bytes", m.currentSizeBytes,
	)
	return events
}

// guardValidation runs fn and converts a panic it raises into an error
// wrapping ErrValidationPanic, so that a bad transaction is rejected instead
// of crashing the node. The usual cause is a ledger rule or Plutus evaluation
// bug, but it covers everything fn runs, the pool's own install step in a
// commit callback included. Deferred frames inside fn unwind first,
// releasing any locks they took. Nothing is rolled back: an admission reads
// everything from the transaction before its commit callback writes, so that
// a panic in those reads leaves the pool unchanged.
//
// completed, not recover()'s result, decides whether fn panicked: recover
// returns nil for panic(nil) under GODEBUG=panicnil=1, which would otherwise
// look like a normal return.
func guardValidation(fn func() error) (err error) {
	completed := false
	defer func() {
		if completed {
			return
		}
		err = fmt.Errorf("%w: %v", ErrValidationPanic, recover())
	}()

	err = fn()
	completed = true

	return err
}
