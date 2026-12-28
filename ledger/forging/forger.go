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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime/debug"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/eras"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/vrf"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
)

// errNoValidTxRefs is returned by buildLeiosEB when all mempool transactions
// are filtered out (invalid hash, zero size, or size > uint32). It is
// treated as a skip rather than a hard failure by checkAndForgeLeiosEB.
var errNoValidTxRefs = errors.New(
	"no valid transaction references for endorser block",
)

// ErrInvalidLeiosAnnouncement marks a confirmed semantic failure in a locally
// built announcement, distinct from unavailable validation state.
var ErrInvalidLeiosAnnouncement = errors.New("invalid Leios announcement")

// ErrLeiosAnnouncementUnavailable marks parent or storage state that cannot
// currently validate a locally built announcement. The ranking block remains
// eligible for adoption because the announcement does not apply ledger effects.
var ErrLeiosAnnouncementUnavailable = errors.New(
	"leios announcement validation unavailable",
)

// Mode represents the forging mode.
type Mode int

const (
	// ModeDev is a simplified mode where the node produces all blocks on a
	// fixed interval without real VRF/KES. Used for single-node devnets.
	ModeDev Mode = iota

	// ModeProduction uses real VRF leader election and KES signing.
	// Requires loaded pool credentials.
	ModeProduction

	// forgeSyncToleranceSlots is the number of slots the chain tip may lag
	// behind the upstream peer tip before the forger skips block production.
	// This accommodates block processing latency and VRF schedule computation
	// time on fast-slot networks (e.g. 100ms devnet slots) while still
	// catching bulk sync.
	forgeSyncToleranceSlots = 100

	// forgeStaleGapThresholdSlots is the slot gap between the chain tip
	// and the slot clock above which the forger logs an error suggesting
	// the database contains data from a different genesis.
	forgeStaleGapThresholdSlots = 1000

	// The local ledger backlog is bounded in blocks because slot gaps vary
	// with block density. The sync tolerance below separately keeps its slot
	// prefilter for network catch-up.
	forgeMaxUnappliedBlocks = 2

	// Reasons for a forge skipped by the primary-chain-tip gate, used as the
	// "reason" label on dingo_forge_stale_tip_skip_total and in the log line.
	forgeStaleTipReasonHashDiverged        = "primary_tip_hash_diverged"
	forgeStaleTipReasonPrimaryTipBehind    = "primary_tip_behind_applied"
	forgeStaleTipReasonPrimaryNotAncestor  = "applied_tip_not_primary_ancestor"
	forgeStaleTipReasonBlockGap            = "unapplied_block_gap"
	forgeStaleTipReasonHeaderFrontier      = "admitted_header_ahead"
	forgeStaleTipReasonPeerHeightGap       = "peer_height_gap"
	forgeStaleTipReasonAppliedStale        = "applied_tip_stale"
	forgeStaleTipReasonEbManifestAhead     = "eb_manifest_ahead"
	forgeStaleTipReasonSharedKESNoUpstream = "shared_kes_no_upstream"
	// A rival is selected for the leader slot, but no safe sibling context
	// is available or the forge fence already reserves the slot. Before
	// leader selection the cached VRF schedule supplies the count.
	forgeStaleTipReasonUnappliedRival = "unapplied_rival_at_leader_slot"
)

const (
	// defaultForgeSelectionRetryMargin is how much of the slot must still
	// be ahead for a second transaction-selection attempt to be worth
	// starting. Selection that finishes after the slot ends produces a
	// block nobody is waiting for any more, so the margin is the point
	// past which the forge stops re-selecting and takes the empty-block
	// fallback instead.
	defaultForgeSelectionRetryMargin = 250 * time.Millisecond

	// defaultForgeSelectionDeadlineMargin is the margin subtracted from the
	// end of the slot to get the instant transaction selection stops at.
	// Zero disables it: selection runs to the end of the mempool, which is
	// what a producer did before in-slot re-selection existed, and how full
	// its blocks get does not change unless an operator asks for it.
	//
	// Truncating a pass is a throughput trade, not a safety bound -- the
	// always-on bound is the snapshot check, which abandons a pass the
	// moment the chain moves under it. An operator who would rather forge a
	// shorter block inside the slot than a full one after it sets this.
	defaultForgeSelectionDeadlineMargin = time.Duration(0)

	// defaultForgeSelectionMaxRetries caps re-selection for one slot. The
	// ledger can publish repeatedly inside a single slot on a busy chain;
	// without a cap a producer would spend the whole slot re-selecting and
	// never reach the fallback.
	defaultForgeSelectionMaxRetries = 3
)

// Result labels for dingo_forge_selection_fallback_total.
const (
	// forgeSelectionResultRetried: selection was aborted by a concurrent
	// ledger publication or chain-tip move and a later attempt in the same
	// slot produced a block.
	forgeSelectionResultRetried = "retried"
	// forgeSelectionResultEmpty: no attempt could complete against a
	// stable snapshot in time, so a transaction-free block was forged to
	// keep the slot.
	forgeSelectionResultEmpty = "empty"
	// forgeSelectionResultLost: this node adopted no block for the slot.
	forgeSelectionResultLost = "lost"
)

// Outcome values for the per-slot "forge timing" log line.
const (
	// forgeTimingOutcomeForged: a completed selection pass produced the
	// block, whether on the first attempt or a later one.
	forgeTimingOutcomeForged = "forged"
	// forgeTimingOutcomeEmpty: the transaction-free fallback produced it.
	forgeTimingOutcomeEmpty = "empty"
	// forgeTimingOutcomeLost: no block was produced for the slot.
	forgeTimingOutcomeLost = "lost"
	// forgeTimingOutcomeSharedKESYielded: another producer sharing this
	// pool's signer already produced its header for the slot.
	forgeTimingOutcomeSharedKESYielded = "shared_kes_yielded"
)

func isSharedKESSlotAlreadySigned(err error) bool {
	var refusal interface{ SharedKESSlotAlreadySigned() }
	return errors.As(err, &refusal)
}

// The "forge timing" line also carries an "adopted" field. outcome describes
// what block production produced; adopted describes whether it reached the
// chain. A block that is built and then dropped by self-validation or
// rejected by AddBlock is outcome=forged/empty with adopted=false, which is
// the combination an operator chasing a slot that yielded nothing needs to
// tell apart from a slot that never built anything at all.

// forgeStaleTipMessage renders the refusal's log message for a reason. Each
// message names the evidence that refused the slot; the "forge skip: " prefix
// is kept so existing log filters still match.
func forgeStaleTipMessage(reason string) string {
	switch reason {
	case forgeStaleTipReasonHashDiverged:
		return "forge skip: primary chain tip diverged from the applied tip at the same slot"
	case forgeStaleTipReasonPrimaryTipBehind:
		return "forge skip: primary chain tip is behind the applied tip"
	case forgeStaleTipReasonPrimaryNotAncestor:
		return "forge skip: applied tip is not an ancestor of the primary chain tip"
	case forgeStaleTipReasonBlockGap:
		return "forge skip: too many primary-chain blocks are unapplied"
	case forgeStaleTipReasonHeaderFrontier:
		return "forge skip: admitted peer header is ahead of the selected block chain"
	case forgeStaleTipReasonPeerHeightGap:
		return "forge skip: corroborated upstream block height is at least K blocks ahead"
	case forgeStaleTipReasonAppliedStale:
		return "forge skip: newest known block is stale"
	case forgeStaleTipReasonEbManifestAhead:
		return "forge skip: corroborated endorser block is ahead of the applied tip"
	case forgeStaleTipReasonSharedKESNoUpstream:
		return "forge skip: shared KES signer has no live upstream"
	default:
		return "forge skip: " + reason
	}
}

// defaultForgeEBSelectionReserve is how much of the slot endorser-block
// construction leaves for everything that must follow it: ranking-block
// assembly, KES signing, local adoption and broadcast. The endorser block's
// hash is committed into the ranking-block header, so the two cannot be
// reordered or overlapped -- the EB body must be final before the header is
// signed. Bounding EB selection by (slot end - reserve) is therefore the
// only way to keep the ranking block inside its slot.
//
// Ranking-block assembly for a certifying block measures in single-digit
// milliseconds (its body is empty; the payload lives in the endorser
// block), so the reserve is dominated by broadcast and adoption.
const defaultForgeEBSelectionReserve = 300 * time.Millisecond

// defaultForgeEBSelectionBudget caps the foreground fallback independently
// of the slot-end reserve. Selection forges the valid prefix accumulated at
// this deadline, leaving most of a one-second leader slot for assembling,
// adopting and broadcasting the endorser and ranking blocks.
const defaultForgeEBSelectionBudget = 350 * time.Millisecond

// Backstops on the endorser-block manifest, applied when ForgerConfig
// leaves the cap unset. They exist so that an embedder constructing a
// forger without going through the node configuration still gets a bound;
// an explicit 0 disables the cap. The reference cap defaults to off: an
// endorser block is bounded by its size and execution units, not by its
// transaction count. The byte cap is a runaway backstop above any endorser
// block size the protocol allows, so it never binds before the chain's own
// limit -- the slot deadline is the operative bound.
//
// internal/config declares the same numbers for its yaml/env defaults and
// cannot import this package; TestForgeEBCapDefaultsArePinned, in each
// package, guards the two copies against drift.
const (
	defaultForgeEBMaxTxRefs uint64 = 0
	defaultForgeEBMaxBytes  uint64 = 25165824 // 24 MiB
)

// BlockForger coordinates block production for a stake pool.
type BlockForger struct {
	// A restart must not replace a worker while the previous loop joins it.
	lifecycleMu sync.Mutex
	mode        Mode
	logger      *slog.Logger

	// Production mode components
	creds            *PoolCredentials
	leaderChecker    LeaderChecker
	slotArbiter      SlotArbiter
	blockBuilder     BlockBuilder
	blockBroadcaster BlockBroadcaster
	confirmedTxs     ConfirmedTxRemover
	blockForged      BlockForgedObserver
	slotClock        SlotClockProvider
	ledgerRole       sdkchain.Ledger
	slotDuration     time.Duration
	opCertLedgerView LedgerView
	eraParams        ProtocolParamsProvider

	// Equal-slot alternative forging. Both are optional and both must be
	// present, alongside a BlockBuilder that implements
	// AlternativeBlockBuilder, for a contested slot to be contested rather
	// than conceded.
	chainContext   AlternativeChainContextProvider
	siblingAdopter SiblingBlockAdopter

	// Slot battle detection
	slotTracker *SlotTracker

	// Duplicate-slot fence. fenceStore is nil when no metadata store is
	// wired (dev mode, embedders); lastForgedSlot is then in-memory
	// only. Both are touched exclusively from the single forge loop
	// goroutine after construction.
	fenceStore     ForgeFenceStore
	lastForgedSlot uint64
	fenceLoaded    bool

	// remoteSignerPreparedSlot is the last leader slot the remote KES
	// signer was asked to prepare for. Forge loop goroutine only.
	remoteSignerPreparedSlot uint64

	// Optional Leios EB forging (nil = relay or pre-Dijkstra era)
	leiosChecker               LeiosProduceChecker
	leiosEBCaster              EndorserBlockBroadcaster
	leiosMempool               MempoolProvider
	leiosValidator             TxValidator
	leiosAnnouncementValidator func(context.Context, ledger.BlockHeader) error
	leiosCerts                 LeiosCertificateProvider
	leiosParent                LeiosParentAnnouncementProvider
	leiosCertTiming            LeiosCertificationTimingChecker
	leiosPrebuild              *leiosPrebuildWorker

	// Prometheus metrics
	metrics *forgingMetrics

	// Configurable forging tolerances
	forgeSyncToleranceSlots     uint64
	forgeUpstreamStalenessSlots uint64
	forgeAppliedStalenessSlots  uint64
	forgeEbStalenessSlots       uint64
	sharedKESSigner             bool
	leiosVerifiedEbSlot         func() uint64
	forgeStaleGapThresholdSlots uint64

	// forgeEBSelectionReserve is the slice of the slot endorser-block
	// selection must leave for ranking-block assembly and broadcast.
	forgeEBSelectionReserve time.Duration

	// Backstops on endorser-block manifest size. Zero means no cap.
	forgeEBMaxTxRefs uint64
	forgeEBMaxBytes  uint64

	// ebCapacityScale reads the share of the protocol's endorser-block
	// capacity to forge with. Nil forges with all of it.
	ebCapacityScale func() float64

	// now reads the wall clock for slot budgeting. Overridden in tests so
	// deadline behaviour is exercised without sleeping.
	now func() time.Time

	// Bounds on re-running transaction selection inside one slot after
	// the chain moved underneath it.
	forgeSelectionRetryMargin    time.Duration
	forgeSelectionDeadlineMargin time.Duration
	forgeSelectionMaxRetries     int

	// Optional self-validation before adoption (nil = disabled)
	blockValidator BlockValidator

	// State
	mu      sync.RWMutex
	running bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// ForgeFenceStore persists the highest slot this node has committed to
// forging. It is the durable half of the duplicate-slot fence: the
// in-memory chain tip is lost on restart, and a tip that has rolled back
// no longer proves which slots were already used.
//
// The fence is written before the block header for a slot is signed, so a
// crash anywhere between signing and adoption still leaves the slot
// recorded. Refusing a slot the node did not actually use costs one
// block; signing a second, different block for a slot whose first block
// may already have reached peers is equivocation.
type ForgeFenceStore interface {
	// LoadLastForgedSlot returns the highest recorded slot and whether
	// any fence has been recorded yet.
	LoadLastForgedSlot() (uint64, bool, error)
	// StoreLastForgedSlot durably records slot as used. It must not
	// return until the record survives a crash.
	StoreLastForgedSlot(slot uint64) error
}

// LeaderChecker determines if the pool should produce a block for a given slot.
type LeaderChecker interface {
	// ShouldProduceBlock returns true if this pool is the leader for the slot.
	ShouldProduceBlock(slot uint64) bool
	// NextLeaderSlot returns the next slot where this pool is leader.
	NextLeaderSlot(fromSlot uint64) (uint64, bool)
}

// SlotObserver is an optional extension of LeaderChecker. The forger reports
// every slot the slot clock reaches to a checker that implements it, before
// any gate or leader selection, so the checker can account for scheduled
// leader slots that the forger then refuses (syncing, stale tip) or never
// evaluates. It is called at most once per forge cycle and must not block.
type SlotObserver interface {
	ObserveSlot(slot uint64)
}

// BlockBuilder constructs blocks from mempool transactions.
type BlockBuilder interface {
	// BuildBlock creates a new block for the given slot.
	// Returns the block and its CBOR encoding.
	BuildBlock(
		ctx context.Context,
		slot uint64,
		kesPeriod uint64,
	) (ledger.Block, []byte, error)
}

// BlockContext names the parent a forged block is built on. It mirrors
// ouroboros-consensus' BlockContext (NodeKernel/Forge.hs): a block number and
// the point the block extends.
//
// A nil *BlockContext means "extend the live chain tip", which is what every
// uncontested slot uses and what BuildBlock does. An explicit context exists
// for the equal-slot case, where the tip already holds a rival block at the
// slot being forged: there the alternative carries the rival's block number
// and names the rival's predecessor as parent, so the two blocks are siblings
// that chain selection arbitrates between.
type BlockContext struct {
	// Parent is the point the forged block names as its parent. It must sit
	// strictly below the forged slot.
	Parent ocommon.Point
	// BlockNumber is the block number the forged block carries. For an
	// equal-slot alternative this is the rival's own block number, not the
	// rival's plus one.
	BlockNumber uint64
	// Rival is the chain tip this block is an alternative to. The builder
	// re-checks it against the live tip and abandons the candidate if the
	// chain has moved, so a contest that is already over costs nothing.
	Rival ochainsync.Tip
}

// AlternativeBlockBuilder constructs a block on an explicitly named parent
// rather than on the live chain tip. A BlockBuilder that does not implement it
// cannot forge the equal-slot alternative, and the forger declines contested
// slots for such a builder exactly as it did before this capability existed.
type AlternativeBlockBuilder interface {
	BuildBlockOnContext(ctx context.Context,
		slot uint64,
		kesPeriod uint64,
		leios LeiosBlockData,
		blockCtx BlockContext,
	) (ledger.Block, []byte, error)
}

// LeiosBlockBuilder constructs Dijkstra blocks with Leios prototype header/body
// extensions. Builders that do not implement it cannot safely announce or
// certify Leios endorser blocks.
type LeiosBlockBuilder interface {
	BuildBlockWithLeios(ctx context.Context,
		slot uint64,
		kesPeriod uint64,
		leios LeiosBlockData,
	) (ledger.Block, []byte, error)
}

// credentialGenerationBlockBuilder lets the production builder consume the
// exact credential generation pinned by BlockForger. It is intentionally
// package-private: BlockBuilder and LeiosBlockBuilder remain API-compatible,
// while DefaultBlockBuilder avoids re-reading mutable shared credentials.
type credentialGenerationBlockBuilder interface {
	buildBlockWithCredentialGeneration(ctx context.Context,
		slot uint64,
		kesPeriod uint64,
		leios LeiosBlockData,
		generation *credentialGeneration,
		constraints blockSelectionConstraints,
		blockCtx *BlockContext,
	) (ledger.Block, []byte, error)
}

// txValidationSettler reports when a stale transaction validation snapshot
// can become current again. TxValidationSettledChan returns a channel closed
// by the next ledger snapshot publication or finished validation transition;
// a caller obtains it before the attempt whose staleness it waits out, so a
// publication during the attempt still wakes it. LedgerState implements it,
// and DefaultBlockBuilder forwards it from its TxValidator.
type txValidationSettler interface {
	TxValidationSettledChan() <-chan struct{}
}

// BlockBroadcaster submits built blocks to the chain.
type BlockBroadcaster interface {
	// AddBlock adds a block to the local chain and propagates to peers.
	AddBlock(ctx context.Context, block ledger.Block, cbor []byte) error
}

// AlternativeChainContextProvider reports the context needed to forge an
// alternative to the block already at the chain tip: the tip itself and the
// point of its immediate predecessor, which becomes the alternative's parent.
// chain.Chain implements it directly.
//
// ok must be false whenever the context cannot be established. The forger then
// declines the contested slot rather than falling back to the live tip, which
// would produce a block whose parent slot equals its own.
type AlternativeChainContextProvider interface {
	TipPredecessor(
		ctx context.Context,
	) (parent ocommon.Point, tip ochainsync.Tip, ok bool)
}

// SiblingBlockAdopter offers a locally forged block that competes with the
// current chain tip -- rather than extending it -- to chain selection, and
// reports whether it was adopted. ledger.LedgerState implements it as
// AdoptLocalForgedSibling.
//
// Losing is a normal outcome, not an error: the block at the tip keeps the
// slot and the forged block is discarded without being diffused.
type SiblingBlockAdopter interface {
	AdoptLocalForgedSibling(
		ctx context.Context,
		block ledger.Block,
	) (adopted bool, err error)
}

// ConfirmedTxRemover removes transactions after the block containing them has
// been adopted locally.
type ConfirmedTxRemover interface {
	// RemoveTxsConfirmedAt removes the transactions the block at slot
	// confirmed.
	RemoveTxsConfirmedAt(slot uint64, hashes []string)
}

// BlockForgedObserver observes blocks after they are successfully built and
// chain adoption has been attempted.
type BlockForgedObserver func(
	block ledger.Block,
	cbor []byte,
	latency time.Duration,
)

// BlockValidator validates a locally-forged block before it is adopted
// onto the local chain and diffused to peers. If ValidateForgedBlock
// returns a non-nil error the block is dropped and neither adopted nor
// diffused.
type BlockValidator interface {
	ValidateForgedBlock(
		ctx context.Context,
		block ledger.Block,
		blockCbor []byte,
	) error
}

// ErrForgedBlockStateChanged is returned, wrapped, by a BlockValidator that
// could not reach a verdict because the ledger state it validates against
// kept changing until the forged slot ended, or moved to a tip that is
// neither the one validation started from nor the block's parent. It says
// nothing about the block's validity. The forger still drops the block, but
// logs a skip rather than a self-validation failure and does not count it on
// dingo_forge_validation_failed_total.
var ErrForgedBlockStateChanged = errors.New(
	"ledger state changed during forged block validation",
)

// ErrForgedBlockLostSelection is returned, wrapped, by a BlockBroadcaster
// when chain selection prefers a competing block at the same height over the
// forged block, so the forged block is not adopted. Like a lost slot battle it
// is an outcome rather than a failure: the forger logs it and does not count
// the slot on cardano_node_metrics_Forge_could_not_forge_int.
var ErrForgedBlockLostSelection = errors.New(
	"forged block lost chain selection",
)

// LeiosProduceChecker is the forge-loop seam into the Leios pipeline.
// It reports whether the slot leader may produce an endorser block for
// the given slot (respects the single-EB-per-slot rule and produce window).
// A nil checker means Leios EB forging is disabled (relay or pre-Dijkstra era).
type LeiosProduceChecker interface {
	MayProduceEndorserBlock(
		slot uint64,
	) (allowed bool, reason string, err error)
}

// LeiosCertifiedEndorserBlock is a certified EB ready for inclusion in a
// Dijkstra ranking block.
type LeiosCertifiedEndorserBlock struct {
	SlotNo            uint64
	EndorserBlockHash lcommon.Blake2b256
	Certificate       *lcommon.LeiosEbCertificate
	AnnouncingRbHash  lcommon.Blake2b256
}

// LeiosCertificateProvider supplies certified EBs and records successful
// inclusion after the certifying ranking block is adopted.
type LeiosCertificateProvider interface {
	EligibleCertifiedEndorserBlocks() []LeiosCertifiedEndorserBlock
	// CertifiedEndorserBlockTxs returns the manifest-order transactions of
	// the complete endorser block at ebSlot, each as the block_transaction
	// CBOR the endorser block serves. A ranking block that certifies it
	// applies these transactions ahead of the endorser block it announces.
	CertifiedEndorserBlockTxs(
		ebHash lcommon.Blake2b256,
		ebSlot uint64,
	) (txs [][]byte, ok bool)
	MarkEndorserBlockEmbedded(ebHash lcommon.Blake2b256, ebSlot uint64)
}

// LeiosParentAnnouncementProvider reports the EB announced by the parent
// ranking block. CertRBs may only certify that announced EB.
type LeiosParentAnnouncementProvider interface {
	ParentLeiosAnnouncement(ctx context.Context) (
		lcommon.Blake2b256,
		lcommon.Blake2b256,
		bool,
		error,
	)
}

// LeiosCertificationTimingChecker decides whether a ranking block at slot may
// certify the endorser block announced by the ranking block at announcingSlot:
// not across an epoch boundary, and not before the announcement, voting and
// diffusion periods have elapsed. A non-nil error means it may not, or that the
// answer could not be determined; either way the forger must not certify.
type LeiosCertificationTimingChecker interface {
	CheckLeiosCertificationTiming(announcingSlot, slot uint64) error
}

// EndorserBlockBroadcaster stores a locally-forged endorser block and
// notifies connected peers via the LeiosNotify protocol. txBodies are the
// referenced transactions' raw CBOR, in manifest order, so the endorser block
// can also be served over leios-fetch.
type EndorserBlockBroadcaster interface {
	BroadcastEndorserBlock(
		slot uint64,
		hash []byte,
		cbor []byte,
		txBodies [][]byte,
	) error
}

// LeiosEndorserBlockAnnouncement is the header extension payload for an
// endorser block announced by a Dijkstra ranking block.
type LeiosEndorserBlockAnnouncement struct {
	Hash lcommon.Blake2b256
	Size uint64
}

// LeiosBlockData carries the Leios prototype data a Dijkstra ranking block
// should commit to. Since prototype-2026w29 a ranking block may certify its
// parent's endorser block and independently announce a new one.
type LeiosBlockData struct {
	Announcement *LeiosEndorserBlockAnnouncement
	Certificate  *lcommon.LeiosEbCertificate
	// rankingTransactions is the exact prefix selected in the same ledger
	// session as the announced endorser block. It is package-private so a
	// custom builder cannot accidentally claim the partition without
	// consuming it.
	rankingTransactions []MempoolTransaction
	rankingBodies       [][]byte
}

func (d LeiosBlockData) empty() bool {
	return d.Announcement == nil && d.Certificate == nil
}

// SlotClockProvider provides current slot information from the slot clock.
type SlotClockProvider interface {
	// CurrentSlot returns the current slot number based on wall-clock time.
	CurrentSlot() (uint64, error)
	// SlotsPerKESPeriod returns the number of slots in a KES period.
	SlotsPerKESPeriod() uint64
	// ChainTip returns the LEDGER-APPLIED tip as a point. It is a point
	// rather than a bare slot because slot alone cannot distinguish an
	// equal-slot fork: chain selection can replace the block at a slot with a
	// competing one at the same slot, and the two tips then differ only by
	// hash. Implementations must return slot and hash from a single snapshot.
	ChainTip() ocommon.Point
	// PrimaryChainTip returns this node's own primary chain tip -- the tip of
	// the primary chain, which the block builder uses as a forged block's
	// parent and which can be ahead of ChainTip while the ledger pipeline is
	// still applying blocks the node has already admitted and selected.
	// Implementations must return slot and hash from a single snapshot.
	PrimaryChainTip() ocommon.Point
	// NextSlotTime returns the wall-clock time when the next slot begins.
	NextSlotTime() (time.Time, error)
	// UpstreamTipSlot returns the latest admitted header slot from upstream
	// peers. Returns 0 if no corroborated target is available.
	UpstreamTipSlot() uint64
	// UpstreamSyncStatus reports whether a live upstream is selected and its
	// corroborated target.
	UpstreamSyncStatus() (targetSlot uint64, active bool)
}

// ForgeSafetyTipProvider supplies the block heights, primary-chain ancestry,
// and crypto-verified header frontier needed to decide whether a block can be
// built from the applied ledger state. A forger without this extension fails
// closed. The primary tip, header frontier, and ancestry result must come from
// one snapshot, and the header frontier must equal or descend from the primary
// tip.
type ForgeSafetyTipProvider interface {
	ForgeTipSnapshot() (ochainsync.Tip, int)
	PrimaryChainTipRelationAndHeader(
		point ocommon.Point,
	) (ochainsync.Tip, ochainsync.Tip, uint64, bool, error)
	UpstreamSyncTip() (ochainsync.Tip, bool)
}

// ChainTipHashProvider is an optional extension of SlotClockProvider.
//
// DEPRECATED, and no longer consulted by this package. It existed because
// the previous SlotClockProvider.ChainTipSlot returned a bare slot, so the
// tip hash had to be fetched through a second, separately-read method;
// ChainTip now returns a point carrying both from one snapshot, which is
// strictly better (the pair cannot straddle two tips), so tipBlockOwnership
// takes the hash from there.
//
// The interface is retained rather than removed because it is exported API
// that implementations outside this repository may still satisfy, and
// satisfying it is harmless. Removing it is a separate API decision.
type ChainTipHashProvider interface {
	// ChainTipHash returns the block hash of the current chain tip, or
	// nil when the chain is empty or the hash is unavailable.
	ChainTipHash() []byte
}

// ForgerConfig holds configuration for the block forger.
type ForgerConfig struct {
	Mode         Mode
	Logger       *slog.Logger
	SlotDuration time.Duration

	// Production mode configuration. Credentials must have passed
	// ValidateKESPeriod so the forger can enforce the genesis KES lifetime.
	Credentials   *PoolCredentials
	LeaderChecker LeaderChecker
	// SlotArbiter, when set, decides a slot this pool leads together with
	// another pool the same node forges for. Only one block per slot can stay
	// on chain, so the node forges for one of them. Nil forges every leader
	// slot.
	SlotArbiter      SlotArbiter
	BlockBuilder     BlockBuilder
	BlockBroadcaster BlockBroadcaster
	ConfirmedTxs     ConfirmedTxRemover
	BlockForged      BlockForgedObserver
	SlotClock        SlotClockProvider

	// OpCertLedgerView supplies the highest OpCert issue-number counter the
	// ledger has observed on chain for this pool. When non-nil, the forge
	// loop pre-flights the candidate counter against it using the same
	// era-scoped rule block application enforces (see
	// ledger/verify_opcert.go validateOpCertCounter), after leader
	// selection but before Leios work and the forge-slot fence -- a stale
	// or gapped counter is rejected there instead of reaching an
	// `AddLocalBlock` call the chain would discard anyway. Nil disables
	// the check (dev mode, embedders without ledger wiring). Requires
	// EraParams.
	OpCertLedgerView LedgerView
	// EraParams supplies the era-defining protocol parameters in effect for
	// the slot being forged, so OpCertLedgerView's counter check applies
	// the correct era-scoped rule: TPraos (Shelley-Alonzo) accepts any
	// forward counter movement, Praos (Babbage onward) additionally
	// rejects one that skips ahead of the last-seen value by more than
	// one. Required whenever OpCertLedgerView is set.
	EraParams ProtocolParamsProvider
	// ChainContext and SiblingAdopter enable forging an alternative when the
	// chain tip already holds a rival block at the slot this node leads --
	// ouroboros-consensus mkCurrentBlockContext's EQ case. Both are
	// optional; with either unset, or with a BlockBuilder that does not
	// implement AlternativeBlockBuilder, a contested slot is declined and
	// counted exactly as it was before this capability existed.
	ChainContext   AlternativeChainContextProvider
	SiblingAdopter SiblingBlockAdopter

	// ForgeFence persists the last-forged-slot fence so a restart cannot
	// sign a second block for a slot this node already used. Nil
	// disables the durable fence, which leaves only the in-memory chain
	// tip guarding against duplicate slots.
	ForgeFence ForgeFenceStore

	// LeiosProduceChecker enables EB forging when non-nil. Requires
	// LeiosEBBroadcaster and LeiosMempool to also be set.
	LeiosProduceChecker LeiosProduceChecker
	// LeiosEBBroadcaster propagates locally-forged EBs to peers.
	LeiosEBBroadcaster EndorserBlockBroadcaster
	// LeiosMempool provides transactions for EB building. May reuse the
	// same MempoolProvider as the RB builder.
	LeiosMempool MempoolProvider
	// LeiosTxValidator re-validates endorser-block transactions against one
	// coherent ledger snapshot before the EB is broadcast. Production wiring
	// supplies LedgerState; nil preserves compatibility for test embedders.
	LeiosTxValidator TxValidator
	// LeiosAnnouncementValidator validates a locally built announcement
	// against the exact signed ranking-block header before that block advances
	// the ledger past its parent. Nil disables the pre-adoption check.
	// A confirmed semantic failure must wrap ErrInvalidLeiosAnnouncement.
	// Parent or storage unavailability must wrap
	// ErrLeiosAnnouncementUnavailable; every other error rejects the forge.
	LeiosAnnouncementValidator func(context.Context, ledger.BlockHeader) error
	// LeiosCertificateProvider supplies certified EBs for Dijkstra CertRBs.
	LeiosCertificateProvider LeiosCertificateProvider
	// LeiosParentAnnouncementProvider supplies the EB hash announced by the
	// parent RB so CertRB selection cannot certify an unrelated EB.
	LeiosParentAnnouncementProvider LeiosParentAnnouncementProvider
	// LeiosCertificationTimingChecker applies the ledger's certification
	// timing rules to CertRB selection. Required with
	// LeiosCertificateProvider.
	LeiosCertificationTimingChecker LeiosCertificationTimingChecker

	// ForgeSyncToleranceSlots controls how far the local chain can lag the
	// upstream tip before forging is skipped. Zero uses the default.
	ForgeSyncToleranceSlots uint64
	// ForgeUpstreamStalenessSlots controls how far the newest locally
	// authenticated frontier may trail the policy-approved upstream target
	// before forging is refused. Zero (the default) DISABLES the bound.
	//
	// The always-on forge gate covers the locally admitted, crypto-verified
	// header frontier. The optional target can also include a peer-advertised
	// head within the bounded Genesis window, which is useful sync-policy
	// evidence but is not authenticated evidence for an always-on gate.
	ForgeUpstreamStalenessSlots uint64
	// ForgeAppliedTipStalenessSlots controls how many slots older than the
	// current slot the newest locally authenticated frontier may be before
	// forging is refused.
	//
	// There is deliberately NO default: zero disables it. A safe value depends
	// on the chain's mean block interval, which the forger cannot see, and
	// getting it wrong is expensive in the direction that matters -- at a
	// 20-slot mean interval a bound of 20 would refuse roughly a third of all
	// leader slots on a perfectly healthy chain, because block arrivals are
	// bursty rather than evenly spaced. ForgeUpstreamStalenessSlots covers the
	// same failure without that hazard by comparing against the network rather
	// than the clock. Operators who know their chain's block rate can set this
	// as a backstop for the one case the upstream comparison cannot see --
	// every peer reporting a stale target -- for which several times the mean
	// block interval is a sane starting point.
	ForgeAppliedTipStalenessSlots uint64
	// ForgeEndorserBlockStalenessSlots controls how far a corroborated Leios
	// endorser block may lead the ledger-applied tip before forging is
	// refused. Zero (the default) DISABLES the bound, and with it the whole
	// endorser-block refusal path.
	//
	// It has its own bound rather than borrowing the local unapplied-block
	// limit. LeiosVerifiedEbSlot is a network-stage value: it
	// advances at leios-notify announcement time, before any header for that
	// slot has to arrive. Sharing one number would tie two unrelated risk
	// budgets together -- widening it to tolerate an endorser-block gap would
	// equally loosen the local coherence check that stops stale-parent
	// forging.
	//
	// Off by default also because the watermark is monotonic and is never
	// lowered on a fork. An endorser block corroborated for a chain this node
	// does not adopt leaves the watermark above the local tip, and an
	// always-on bound would then refuse leader slots for as long as the local
	// chain sits below that slot -- with every local indicator reading
	// healthy. Operators who enable it should set it well above the expected
	// announcement-to-apply lag.
	ForgeEndorserBlockStalenessSlots uint64
	// SharedKESSigner requires a live upstream connection before forging. A
	// shared sign-mode KES agent accepts only the first header for a slot, so a
	// disconnected producer must not consume that signature on a stale parent.
	// False preserves the intentional no-upstream behavior of a solo producer.
	SharedKESSigner bool
	// LeiosVerifiedEbSlot optionally reports the highest slot for which this
	// node has corroborated a Leios endorser block, which is proof a ranking
	// block exists at that slot even if its header has not arrived. Advisory
	// and monotonic; nil disables the signal.
	LeiosVerifiedEbSlot func() uint64
	// ForgeStaleGapThresholdSlots controls when to log an error if the
	// chain tip is far ahead of the slot clock. Zero uses the default.
	ForgeStaleGapThresholdSlots uint64

	// ForgeEBSelectionReserve is how much of the slot endorser-block
	// transaction selection must leave for ranking-block assembly,
	// signing and broadcast. Zero uses
	// defaultForgeEBSelectionReserve.
	ForgeEBSelectionReserve time.Duration

	// ForgeEBMaxTxRefs caps the transaction references a forged endorser
	// block may carry; ForgeEBMaxBytes caps their total size. Nil takes
	// the built-in default, so a forger built without node configuration
	// is still bounded; a non-nil 0 disables the cap. These are
	// backstops: the slot deadline is the operative bound whenever the
	// slot clock can answer. The protocol parameters and the endorser
	// block encoding's own limits bound the block whatever these say.
	ForgeEBMaxTxRefs *uint64
	ForgeEBMaxBytes  *uint64

	// LeiosEBCapacityScale reads the share of the protocol's endorser-block
	// capacity to forge with, in [0, 1]. Nil forges with all of it.
	LeiosEBCapacityScale func() float64

	// ForgeSelectionRetryMargin is how much of the slot must remain for
	// the forger to re-run transaction selection after a concurrent
	// ledger publication invalidated the candidate block. Zero uses
	// defaultForgeSelectionRetryMargin.
	//
	// This bounds retrying only. It does not truncate a selection pass and
	// so has no effect on how full a block gets; that is
	// ForgeSelectionDeadlineMargin.
	ForgeSelectionRetryMargin time.Duration
	// ForgeSelectionDeadlineMargin, when positive, stops transaction
	// selection at the end of the slot less this margin and forges what has
	// been selected so far. It is a throughput setting: it trades a fuller
	// block for one that is finished inside its slot, and the transactions
	// it leaves behind stay in the mempool for the next block.
	//
	// Zero, the default, leaves selection untruncated, which is what a
	// producer did before in-slot re-selection existed. Safety does not
	// depend on it: a pass is abandoned the moment the chain moves under it
	// regardless of this setting, and a slot that runs out of time still
	// ends in the transaction-free fallback rather than in nothing.
	ForgeSelectionDeadlineMargin time.Duration
	// ForgeSelectionMaxRetries caps re-selection attempts within one
	// slot. Zero uses defaultForgeSelectionMaxRetries; negative disables
	// retrying.
	ForgeSelectionMaxRetries int

	// BlockValidator runs its implementation's checks before AddBlock.
	// A failure prevents adoption and diffusion. The node always supplies
	// aggregate reference-script validation and, unless an operator
	// explicitly opts out via ValidateForgedBlock=false (fail closed by
	// default), full VRF/KES header crypto, body-hash, and per-tx ledger rule
	// validation too. Nil disables validation for callers embedding this
	// package directly.
	BlockValidator BlockValidator

	// ConsensusRole, when set, answers the leader check and validates each
	// forged block in place of LeaderChecker and BlockValidator. A role that
	// also implements SlotObserver receives every slot the forger observes.
	ConsensusRole sdkchain.Consensus
	// NetworkRole, when set, adopts and propagates each forged block in place
	// of BlockBroadcaster.
	NetworkRole sdkchain.Network
	// LedgerRole, when set, supplies the ledger-applied tip in place of
	// SlotClock.ChainTip. The tip and security parameter the forge gates read
	// together still come from ForgeSafetyTipProvider, because the role
	// returns them from separate calls that can straddle an era change.
	LedgerRole sdkchain.Ledger

	// Prometheus metrics registry (optional)
	PromRegistry prometheus.Registerer
}

// NewBlockForger creates a new block forger.
func NewBlockForger(cfg ForgerConfig) (*BlockForger, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	if cfg.SlotDuration == 0 {
		cfg.SlotDuration = time.Second // Default 1 second slots
	}
	if cfg.ConsensusRole != nil {
		cfg.LeaderChecker = consensusLeaderChecker{role: cfg.ConsensusRole}
		cfg.BlockValidator = consensusBlockValidator{role: cfg.ConsensusRole}
	}
	if cfg.NetworkRole != nil {
		cfg.BlockBroadcaster = networkBlockBroadcaster{role: cfg.NetworkRole}
	}

	f := &BlockForger{
		mode:                       cfg.Mode,
		logger:                     cfg.Logger,
		slotDuration:               cfg.SlotDuration,
		creds:                      cfg.Credentials,
		leaderChecker:              cfg.LeaderChecker,
		slotArbiter:                cfg.SlotArbiter,
		blockBuilder:               cfg.BlockBuilder,
		blockBroadcaster:           cfg.BlockBroadcaster,
		confirmedTxs:               cfg.ConfirmedTxs,
		blockForged:                cfg.BlockForged,
		slotClock:                  cfg.SlotClock,
		ledgerRole:                 cfg.LedgerRole,
		slotTracker:                NewSlotTracker(),
		leiosChecker:               cfg.LeiosProduceChecker,
		leiosEBCaster:              cfg.LeiosEBBroadcaster,
		leiosMempool:               cfg.LeiosMempool,
		leiosValidator:             cfg.LeiosTxValidator,
		leiosAnnouncementValidator: cfg.LeiosAnnouncementValidator,
		leiosCerts:                 cfg.LeiosCertificateProvider,
		leiosParent:                cfg.LeiosParentAnnouncementProvider,
		leiosCertTiming:            cfg.LeiosCertificationTimingChecker,
		blockValidator:             cfg.BlockValidator,
		fenceStore:                 cfg.ForgeFence,
		opCertLedgerView:           cfg.OpCertLedgerView,
		eraParams:                  cfg.EraParams,
		chainContext:               cfg.ChainContext,
		siblingAdopter:             cfg.SiblingAdopter,
	}
	if cfg.ForgeSyncToleranceSlots == 0 {
		cfg.ForgeSyncToleranceSlots = forgeSyncToleranceSlots
	}
	if cfg.ForgeStaleGapThresholdSlots == 0 {
		cfg.ForgeStaleGapThresholdSlots = forgeStaleGapThresholdSlots
	}
	if cfg.ForgeSelectionRetryMargin <= 0 {
		cfg.ForgeSelectionRetryMargin = defaultForgeSelectionRetryMargin
	}
	if cfg.ForgeSelectionDeadlineMargin < 0 {
		cfg.ForgeSelectionDeadlineMargin = defaultForgeSelectionDeadlineMargin
	}
	if cfg.ForgeSelectionMaxRetries == 0 {
		cfg.ForgeSelectionMaxRetries = defaultForgeSelectionMaxRetries
	}
	if cfg.ForgeSelectionMaxRetries < 0 {
		cfg.ForgeSelectionMaxRetries = 0
	}
	f.forgeSyncToleranceSlots = cfg.ForgeSyncToleranceSlots
	f.forgeStaleGapThresholdSlots = cfg.ForgeStaleGapThresholdSlots
	f.forgeUpstreamStalenessSlots = cfg.ForgeUpstreamStalenessSlots
	f.forgeAppliedStalenessSlots = cfg.ForgeAppliedTipStalenessSlots
	f.forgeEbStalenessSlots = cfg.ForgeEndorserBlockStalenessSlots
	f.sharedKESSigner = cfg.SharedKESSigner
	f.leiosVerifiedEbSlot = cfg.LeiosVerifiedEbSlot
	if cfg.ForgeEBSelectionReserve <= 0 {
		cfg.ForgeEBSelectionReserve = defaultForgeEBSelectionReserve
	}
	f.forgeEBSelectionReserve = cfg.ForgeEBSelectionReserve
	f.forgeEBMaxTxRefs = defaultForgeEBMaxTxRefs
	if cfg.ForgeEBMaxTxRefs != nil {
		f.forgeEBMaxTxRefs = *cfg.ForgeEBMaxTxRefs
	}
	f.forgeEBMaxBytes = defaultForgeEBMaxBytes
	if cfg.ForgeEBMaxBytes != nil {
		f.forgeEBMaxBytes = *cfg.ForgeEBMaxBytes
	}
	f.ebCapacityScale = cfg.LeiosEBCapacityScale
	f.now = time.Now

	f.forgeSelectionRetryMargin = cfg.ForgeSelectionRetryMargin
	f.forgeSelectionDeadlineMargin = cfg.ForgeSelectionDeadlineMargin
	f.forgeSelectionMaxRetries = cfg.ForgeSelectionMaxRetries

	if cfg.Mode == ModeProduction {
		if cfg.Credentials == nil || !cfg.Credentials.IsLoaded() {
			return nil, errors.New(
				"production mode requires loaded credentials",
			)
		}
		if cfg.LeaderChecker == nil {
			return nil, errors.New("production mode requires leader checker")
		}
		if cfg.BlockBuilder == nil {
			return nil, errors.New("production mode requires block builder")
		}
		if cfg.BlockBroadcaster == nil {
			return nil, errors.New("production mode requires block broadcaster")
		}
		if cfg.SlotClock == nil {
			return nil, errors.New("production mode requires slot clock")
		}
		if _, ok := cfg.SlotClock.(ForgeSafetyTipProvider); !ok {
			return nil, errors.New(
				"production mode requires forge safety tip snapshots",
			)
		}
		generation := cfg.Credentials.acquireCredentialGeneration()
		_, _, _, err := generation.validatedKESProtocolLifetime()
		generation.release()
		if err != nil {
			return nil, fmt.Errorf(
				"production mode requires a validated KES protocol lifetime: %w",
				err,
			)
		}
		if cfg.LeiosProduceChecker != nil && cfg.LeiosTxValidator == nil {
			return nil, errors.New(
				"production Leios forging requires transaction validator",
			)
		}
		if cfg.LeiosProduceChecker != nil &&
			cfg.LeiosAnnouncementValidator == nil {
			return nil, errors.New(
				"production Leios forging requires announcement validator",
			)
		}
	}
	if cfg.LeiosProduceChecker != nil {
		if cfg.LeiosEBBroadcaster == nil {
			return nil, errors.New(
				"LeiosProduceChecker requires LeiosEBBroadcaster",
			)
		}
		if cfg.LeiosMempool == nil {
			return nil, errors.New("LeiosProduceChecker requires LeiosMempool")
		}
	}
	if cfg.LeiosCertificateProvider != nil &&
		cfg.LeiosParentAnnouncementProvider == nil {
		return nil, errors.New(
			"leios certificate provider requires LeiosParentAnnouncementProvider",
		)
	}
	if cfg.LeiosCertificateProvider != nil &&
		cfg.LeiosCertificationTimingChecker == nil {
		return nil, errors.New(
			"leios certificate provider requires LeiosCertificationTimingChecker",
		)
	}
	if cfg.OpCertLedgerView != nil && cfg.EraParams == nil {
		return nil, errors.New(
			"OpCertLedgerView requires EraParams to resolve the era-scoped opcert counter rule",
		)
	}

	// Load the persisted fence before the forger can be started. A store
	// that cannot be read offers no duplicate-slot protection, so fail
	// wiring rather than start a producer without it.
	if f.fenceStore != nil {
		slot, ok, err := f.fenceStore.LoadLastForgedSlot()
		if err != nil {
			return nil, fmt.Errorf("failed to load forge fence: %w", err)
		}
		f.lastForgedSlot = slot
		f.fenceLoaded = ok
		if ok {
			cfg.Logger.Info(
				"loaded last-forged-slot fence",
				"last_forged_slot", slot,
			)
		}
	} else if cfg.Mode == ModeProduction {
		cfg.Logger.Warn(
			"no forge fence store configured; duplicate-slot " +
				"protection will not survive a restart",
		)
	}

	if cfg.PromRegistry != nil {
		f.metrics = initForgingMetrics(cfg.PromRegistry)
		if cfg.Mode == ModeProduction {
			f.registerCredentialMetrics(cfg.PromRegistry, cfg.OpCertLedgerView)
		}
	}

	// Set static OpCert gauges immediately so SPO dashboards show
	// certificate info without waiting for the first forged block.
	// Dynamic gauges (currentKESPeriod, remainingKESPeriods) are
	// updated on every slot-win in updateKESMetrics().
	if f.metrics != nil && f.creds != nil {
		generation := f.creds.acquireCredentialGeneration()
		f.updateKESPolicyMetrics(generation)
		generation.release()
	}

	// If the builder re-validates transactions, then its panics are counted
	// beside the forger's own, so that an operator sees a pooled transaction
	// that keeps panicking.
	if builder, ok := cfg.BlockBuilder.(txPanicReportingBuilder); ok {
		builder.setTxValidationPanicReporter(f.reportTxValidationPanic)
	}

	return f, nil
}

// Start begins the block forging process.
// The provided context controls the forger's lifecycle.
func (f *BlockForger) Start(ctx context.Context) error {
	f.lifecycleMu.Lock()
	defer f.lifecycleMu.Unlock()
	f.mu.Lock()
	if f.running {
		f.mu.Unlock()
		return errors.New("forger already running")
	}
	f.running = true

	ctx, cancel := context.WithCancel(ctx)
	f.cancel = cancel
	if f.mode == ModeProduction && f.leiosChecker != nil &&
		f.leiosMempool != nil {
		_, canPrepare := f.leiosChecker.(LeiosPreparationChecker)
		if _, ok := f.leiosValidator.(ParallelLeiosSelectionProvider); ok && canPrepare {
			f.leiosPrebuild = newLeiosPrebuildWorker(
				ctx,
				f.prepareUpcomingLeiosEndorserBlock,
				f.observeLeiosPrebuild,
			)
		}
	}
	f.wg.Add(1)
	f.mu.Unlock()

	f.logger.Info("block forger started", "mode", f.modeString())

	// Set initial KES period metrics so dashboards show correct values
	// immediately rather than waiting for the first block production.
	if f.metrics != nil && f.slotClock != nil && f.creds != nil {
		if slotsPerKES := f.slotClock.SlotsPerKESPeriod(); slotsPerKES > 0 {
			if currentSlot, err := f.slotClock.CurrentSlot(); err == nil {
				if kesPeriod, err := CurrentKESPeriod(
					currentSlot,
					slotsPerKES,
				); err == nil {
					generation := f.creds.acquireCredentialGeneration()
					f.updateKESMetrics(kesPeriod, generation)
					generation.release()
				}
			}
		}
	}

	go f.runLoop(ctx)
	return nil
}

// Stop stops the block forging process.
// It blocks until the runLoop goroutine has exited.
func (f *BlockForger) Stop() {
	f.lifecycleMu.Lock()
	defer f.lifecycleMu.Unlock()
	f.mu.Lock()
	if !f.running {
		f.mu.Unlock()
		return
	}

	f.running = false
	if f.cancel != nil {
		f.cancel()
	}
	f.mu.Unlock()

	// Wait for the goroutine to finish before returning
	f.wg.Wait()
	f.logger.Info("block forger stopped")
}

// IsRunning returns true if the forger is currently running.
func (f *BlockForger) IsRunning() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.running
}

// runLoop is the main forging loop.
func (f *BlockForger) runLoop(ctx context.Context) {
	defer f.wg.Done()
	defer func() {
		if f.leiosPrebuild != nil {
			f.leiosPrebuild.stop()
		}
		f.mu.Lock()
		f.running = false
		f.mu.Unlock()
	}()

	if f.mode == ModeProduction {
		f.runLoopSlotAligned(ctx)
	} else {
		f.runLoopTicker(ctx)
	}
}

// runLoopSlotAligned wakes at each slot boundary so the forger can
// produce before peer blocks arrive.
func (f *BlockForger) runLoopSlotAligned(ctx context.Context) {
	retries := 0
	for {
		nextSlot, err := f.slotClock.NextSlotTime()
		if err != nil {
			retries++
			if f.metrics != nil {
				f.metrics.slotClockErrors.Inc()
			}
			// Log warning periodically so operators see why forger is stuck
			if retries%50 == 1 {
				f.logger.Warn(
					"slot clock not ready, retrying",
					"error", err,
					"retries", retries,
				)
			}
			// Exponential backoff: 100ms, 200ms, 400ms, ... capped at 5s
			backoff := min(
				time.Duration(100<<min(retries-1, 6))*time.Millisecond,
				5*time.Second,
			)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				continue
			}
		}
		retries = 0

		sleepDur := max(time.Until(nextSlot), 0)

		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			if err := f.checkAndForge(ctx); err != nil {
				f.logger.Error("forge check failed", "error", err)
			}
		}
	}
}

// runLoopTicker uses a fixed interval ticker for dev mode.
func (f *BlockForger) runLoopTicker(ctx context.Context) {
	ticker := time.NewTicker(f.slotDuration)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := f.checkAndForge(ctx); err != nil {
				f.logger.Error("forge check failed", "error", err)
			}
		}
	}
}

// checkAndForge checks if we should forge a block and does so if appropriate.
func (f *BlockForger) checkAndForge(ctx context.Context) error {
	switch f.mode {
	case ModeDev:
		// Dev mode: forge on every tick (handled elsewhere in existing code)
		return nil
	case ModeProduction:
		return f.checkAndForgeProduction(ctx)
	default:
		return fmt.Errorf("unknown forging mode: %d", f.mode)
	}
}

// kesLifetimeRefusal is a forging refusal decided from the operational
// certificate lifetime, held until leader eligibility is known.
type kesLifetimeRefusal struct {
	message string
	attrs   []any
	// fault is set for a KES state failure that is not a lifetime decision,
	// such as unloaded credentials. It is returned to the caller rather than
	// logged and swallowed, so a genuine fault is never hidden.
	fault error
}

// checkAndForgeProduction implements production mode forging.
func (f *BlockForger) checkAndForgeProduction(
	ctx context.Context,
) (retErr error) {
	forgeStartTime := time.Now()
	var attempt *forgeAttempt
	if tracing.Complete() {
		ctx, attempt = beginForgeAttempt(ctx, forgeStartTime)
		if f.creds != nil {
			poolID := f.creds.GetPoolID()
			attempt.span.SetAttributes(
				attribute.String("forge.pool", hex.EncodeToString(poolID[:])),
			)
		}
		defer func() { attempt.finish(ctx, retErr) }()
	}

	// Get current slot from slot clock
	currentSlot, err := f.slotClock.CurrentSlot()
	if err != nil {
		return fmt.Errorf("failed to get current slot: %w", err)
	}
	if attempt != nil {
		attempt.span.SetAttributes(tracing.Unsigned("forge.slot", currentSlot))
	}
	if f.leiosPrebuild != nil {
		f.leiosPrebuild.expire(currentSlot)
		defer f.scheduleLeiosPrebuild(currentSlot)
	}
	// Every exit reports this pool's outcome for the slot to the arbiter, so
	// a pool of this node that yielded the slot to this one forges it when
	// this one refuses or fails (see SlotArbiter). Adoption reports at once,
	// before the observer runs; the deferred call reports any other exit.
	slotReported := false
	reportSlot := func(adopted bool) {
		if !slotReported {
			slotReported = true
			f.reportSlotSafe(currentSlot, adopted)
		}
	}
	defer reportSlot(false)
	f.observeSlotSafe(currentSlot)
	f.prepareRemoteSignerForUpcomingLeaderSlot(currentSlot)

	// Advance the KES state on every wall-clock slot, before any chain gate or
	// leader selection can return early. This is the forward-security
	// boundary: a slot that this pool does not lead still retires the previous
	// signing period, and the first period outside the operational
	// certificate's half-open lifetime erases the active signing handle.
	slotsPerKESPeriod := f.slotClock.SlotsPerKESPeriod()
	if slotsPerKESPeriod == 0 {
		return errors.New("slots per KES period is zero")
	}
	kesPeriod, err := CurrentKESPeriod(currentSlot, slotsPerKESPeriod)
	if err != nil {
		return err
	}
	var endKES func(...attribute.KeyValue)
	if attempt != nil {
		endKES = beginForgePhase(ctx, "block.forge.kes_advance")
	}
	opCertStart, maxEvolutions, opCertExpiry, stateErr := f.creds.updateKESForSlot(
		kesPeriod,
	)
	if endKES != nil {
		endKES(tracing.Unsigned("forge.kes_period", kesPeriod),
			attribute.Bool("forge.phase.failed", stateErr != nil))
	}
	metricsGeneration := f.creds.acquireCredentialGeneration()
	if attempt != nil {
		attempt.span.SetAttributes(
			tracing.Unsigned(
				"forge.credential_generation",
				metricsGeneration.id,
			),
		)
	}
	f.updateKESMetrics(kesPeriod, metricsGeneration)
	metricsGeneration.release()
	// The KES state above is updated unconditionally, but a refusal caused by
	// the certificate lifetime is only a lost block when this pool leads the
	// slot. Record the refusal here and report it after leader eligibility is
	// established, so a non-leader slot neither counts nor logs it.
	var kesRefusal *kesLifetimeRefusal
	switch {
	case stateErr != nil && (maxEvolutions == 0 || opCertExpiry == 0):
		kesRefusal = &kesLifetimeRefusal{
			message: "forge skip: KES protocol lifetime is not validated",
			attrs: []any{
				"slot", currentSlot,
				"current_kes_period", kesPeriod,
				"error", stateErr,
			},
		}
	case kesPeriod < opCertStart:
		kesRefusal = &kesLifetimeRefusal{
			message: "forge skip: operational certificate is not yet valid",
			attrs: []any{
				"slot", currentSlot,
				"current_kes_period", kesPeriod,
				"opcert_start_period", opCertStart,
				"opcert_expiry_period", opCertExpiry,
				"max_kes_evolutions", maxEvolutions,
			},
		}
	case kesPeriod >= opCertExpiry:
		kesRefusal = &kesLifetimeRefusal{
			message: "forge skip: operational certificate expired; rotate the operational certificate",
			attrs: []any{
				"slot", currentSlot,
				"current_kes_period", kesPeriod,
				"opcert_start_period", opCertStart,
				"opcert_expiry_period", opCertExpiry,
				"max_kes_evolutions", maxEvolutions,
			},
		}
	case stateErr != nil:
		kesRefusal = &kesLifetimeRefusal{
			fault: fmt.Errorf("failed to update KES period: %w", stateErr),
		}
	}

	// One reading of the evidence the tip gates decide this slot from, and
	// one verdict computed from it. evaluateTipGates is the single function
	// that decides a slot against the applied, selected-block, and admitted
	// header frontiers (see forgeTipGates). Every build
	// attempt made later in this cycle re-reads that evidence and runs the
	// same function (tipGatesRefuseSlot), so the decision taken here and the
	// one taken before a retry or the fallback cannot drift apart.
	//
	// The endorser-block watermark and the upstream sync reading are taken
	// once per cycle, after the tips; the upstream pair is shared by the
	// staleness bound and the sync gate, both of which evaluateTipGates
	// decides (see the sync gate below for why a second read would be
	// wrong). The build attempts re-read the local frontiers and carry the
	// cycle's network readings rather than taking their own; see forgeTipReading.
	reading := f.readTipEvidence(currentSlot)
	if reading.safetyErr != nil {
		return reading.safetyErr
	}
	reading.ebSlot = f.readEbEvidence(currentSlot)
	upstreamTipInfo, upstreamLive := f.slotClock.(ForgeSafetyTipProvider).UpstreamSyncTip()
	reading.upstreamTarget = upstreamTipInfo.Point.Slot
	reading.upstreamBlockNumber = upstreamTipInfo.BlockNumber
	reading.upstreamLive = upstreamLive
	gates := f.evaluateTipGates(reading)
	appliedTip, primaryTip := gates.appliedTip, gates.primaryTip
	tipSlot := gates.tipSlot
	parentSlot := gates.parentSlot
	applyGap := gates.applyGap
	forgeGap := gates.forgeGap
	upstreamTarget := gates.upstreamTarget
	// Selected once here, acted on after the leader check below.
	staleTipReason := gates.staleReason

	// Skip if the chain has already moved PAST the current slot.
	// A tip beyond currentSlot means any block we produced would fork
	// the chain below its own tip. A tip AT currentSlot is the
	// contested case and is handled after leader selection below:
	// ouroboros-consensus mkCurrentBlockContext declines only for GT
	// and treats EQ as a slot battle.
	// Count every slot check (matches cardano-node
	// Forge.about_to_lead)
	//
	// dingo_forge_tip_gap_slots reports the network-relative forge gap
	// (the newest selected block or admitted verified header minus the
	// applied tip) on EVERY leader check. It previously
	// reset to 0 here and was only set non-zero on the two skip paths below,
	// so the case that matters -- proceeding to forge while the applied tip
	// trails the primary chain tip -- reported a gap of exactly 0, and the
	// gauge read 0 on
	// producers that were forging tens of slots stale. The skip paths no
	// longer overwrite it with their own, differently-defined gaps (tip ahead
	// of the slot clock; upstream ahead of the tip); both are still logged,
	// and the sync skip still has its own counter, so the gauge now has one
	// meaning instead of three.
	if f.metrics != nil {
		f.metrics.forgeAboutToLead.Inc()
		f.metrics.tipGapSlots.Set(float64(forgeGap))
	}

	// Strictly PAST the current slot, measured against parentSlot -- the slot
	// the forged block's parent would actually be at -- rather than the applied
	// tip alone. Comparing against the applied tip alone misses a primary
	// chain tip that is ahead of the current slot (applied 199, current 200,
	// primary tip 201), which otherwise reaches the builder and produces a
	// block whose parent sits at a LATER slot than the block itself.
	//
	// The comparison is strict so an EQUAL slot survives to the two cases
	// below, which distinguish a competing block at the applied tip from one
	// only on the primary chain tip. Dropping equal slots here would also
	// collide with the contested-slot handling above, which needs them.
	//
	// No counter moves on this refusal. It runs before checkLeaderSafe, so
	// the slot may never have been this node's to forge -- on a node whose
	// clock trails the network it fires for any peer block that arrives a
	// slot early -- and leaving it uncounted is what keeps could_not_forge
	// counting lost blocks rather than leader checks. The same condition met
	// DURING production does reach could_not_forge, because leadership is
	// proven by then; see errChainTipAheadOfSlot. A scheduled leader slot
	// swallowed here is still attributable: logGateSkip raises the line to
	// Warn with leader_slot.
	//
	// "Counts lost blocks" is the intent of the counter, not an invariant it
	// holds: could_not_forge is not exclusively a record of slots this node
	// was established to lead. The slot battle lost under the forge fence
	// increments it before the leader check, because the fence itself
	// establishes that this node led the slot. The three forging-key validity
	// refusals (KES protocol lifetime, operational certificate not yet valid,
	// operational certificate expired) are decided at the top of the slot but
	// counted and logged only once the leader check says this node leads, so
	// the counter stays a lost-block count while the keys are invalid.
	if gates.tipAheadOfSlot() {
		// Detect stale data: if the tip is far ahead of the slot clock,
		// the database likely contains chain data from a different genesis.
		// Use subtraction (safe here since parentSlot > currentSlot from
		// the outer check) to avoid uint64 overflow on the addition.
		gap := parentSlot - currentSlot
		if gap > f.forgeStaleGapThresholdSlots {
			// This gate also runs before leader selection, so it
			// swallows a scheduled leader slot as silently as the
			// skips routed through logGateSkip. The stale-genesis
			// diagnosis stays at Error, but carry the same
			// leader_slot marker so a lost block is still
			// attributable. Reuse isScheduledLeaderSlot rather
			// than repeating the schedule lookup.
			attrs := []any{
				"current_slot",
				currentSlot,
				"tip_slot",
				tipSlot,
				"primary_tip_slot",
				primaryTip.Slot,
				"slot_gap",
				gap,
			}
			if f.isScheduledLeaderSlot(currentSlot) {
				attrs = append(attrs, "leader_slot", true)
			}
			f.logger.Error(
				"chain tip is far ahead of slot clock; database may contain data from a different genesis",
				attrs...,
			)
		} else {
			f.logGateSkip(
				currentSlot,
				"forge skip: chain tip is ahead of the current slot",
				"current_slot", currentSlot,
				"tip_slot", tipSlot,
				"primary_tip_slot", primaryTip.Slot,
			)
		}
		return nil
	}

	// The tip is at the current slot. Before treating that as a
	// contested slot, work out whether the block sitting there is one
	// this node produced.
	if gates.appliedTipAtSlot() {
		ownership, ourHash, tipHash := f.tipBlockOwnership(currentSlot)
		fenceCovers := f.fenceLoaded && currentSlot <= f.lastForgedSlot
		switch {
		case ownership == tipOwnershipOurs:
			// The slot-aligned loop has simply re-entered a slot
			// whose block is provably ours. Not a contested slot,
			// and the fence would refuse it anyway.
			f.logger.Debug(
				"forge skip: slot already has our own block",
				"current_slot", currentSlot,
				"tip_slot", tipSlot,
				"last_forged_slot", f.lastForgedSlot,
				"matched_by", "forged_block_hash",
			)
			return nil
		case ownership == tipOwnershipRival && fenceCovers:
			// We committed to this slot and a rival's block is what
			// the chain adopted for it. The fence still forbids
			// forging: a second, different block for a slot whose
			// first block may already have reached peers is
			// equivocation, and losing a battle is not a licence to
			// equivocate. But this is a slot battle we lost, not
			// "the tip block is ours", and dropping it at Debug is
			// exactly the silent loss the Info-level log avoids.
			//
			// slotBattlesTotal is deliberately NOT incremented here.
			// Reaching this case means a block other than ours was
			// accepted at a slot SlotTracker says we forged, and the
			// only path that accepts a peer's block already ran
			// LedgerState.checkSlotBattle over the same tracker
			// (node wiring points ForgedBlockChecker at this
			// forger's SlotTracker and SlotBattleRecorder at this
			// forger), which found the same hash mismatch and
			// counted the battle. chainsync owns that count;
			// counting it again here would double it.
			f.incCouldNotForge()
			f.logger.Warn(
				"slot battle lost: rival block at tip for a slot this node already forged",
				"current_slot",
				currentSlot,
				"tip_slot",
				tipSlot,
				"last_forged_slot",
				f.lastForgedSlot,
				"our_block_hash",
				hex.EncodeToString(ourHash),
				"tip_block_hash",
				hex.EncodeToString(tipHash),
			)
			return nil
		case fenceCovers:
			// Ownership is inconclusive, but the fence says this
			// node already committed to the slot, so it is not
			// available regardless of who holds the tip.
			f.logger.Debug(
				"forge skip: slot already has our own block",
				"current_slot", currentSlot,
				"tip_slot", tipSlot,
				"last_forged_slot", f.lastForgedSlot,
				"matched_by", "forge_fence",
			)
			return nil
		}
		// Neither signal claims the slot: fall through and let leader
		// selection and the contested-slot branch account for it.
	}

	// When only the selected block tip holds the slot, use its hash for
	// ownership. A sibling can be forged on the applied ledger state if
	// that state belongs to the rival's immediate predecessor.
	var altBlockContext *BlockContext
	if gates.unappliedBlockAtSlot() {
		if ownership, matchedBy := f.unappliedTipOwnership(
			currentSlot,
			primaryTip.Hash,
		); ownership == tipOwnershipOurs {
			f.logger.Debug(
				"forge skip: slot already has our own block",
				"current_slot", currentSlot,
				"tip_slot", tipSlot,
				"primary_tip_slot", primaryTip.Slot,
				"last_forged_slot", f.lastForgedSlot,
				"matched_by", matchedBy,
			)
			return nil
		}
		fenceCovers := f.fenceLoaded && currentSlot <= f.lastForgedSlot
		if !fenceCovers {
			if blockCtx, ok := f.unappliedAlternativeContext(ctx, gates); ok {
				altBlockContext = &blockCtx
			}
		}
		if altBlockContext == nil {
			detail := "safe_alternative_context_unavailable"
			if fenceCovers {
				detail = "forge_slot_already_reserved"
			}
			leaderSlot := f.isScheduledLeaderSlot(currentSlot)
			if leaderSlot && f.metrics != nil {
				f.metrics.forgeStaleTipSkipUnappliedRival.Inc()
			}
			f.logGateSkipScheduled(
				leaderSlot,
				"forge skip: primary chain tip already has a block at this slot",
				"reason",
				forgeStaleTipReasonUnappliedRival,
				"detail",
				detail,
				"current_slot",
				currentSlot,
				"tip_slot",
				tipSlot,
				"primary_tip_slot",
				primaryTip.Slot,
			)
			return nil
		}
	}

	// Skip if the chain is still syncing from a peer.
	// Compare against the admitted upstream header frontier rather than the
	// wall clock. Forging while syncing creates blocks that conflict
	// with the peer's chain, causing persistent header mismatches
	// and resync loops.
	// See forgeSyncToleranceSlots for the tolerance rationale.
	//
	// The snapshot is the one read once near the top of this cycle, not a
	// second read. LedgerState derives (target, active) from the active
	// connection and syncUpstreamState, both of which move, so two reads let
	// one forge cycle evaluate the staleness bound and this gate against
	// different pairs -- and let a refusal log an upstream_target_slot this
	// gate never saw. See TestForgeReadsUpstreamSyncTipOncePerCycle.
	//
	// The verdict comes from evaluateTipGates, like every other gate here,
	// so each later build attempt re-decides it against a freshly read
	// applied tip rather than inheriting this one. A node whose tip rolls
	// back mid-selection is behind the network by the time the retry or the
	// fallback builds, and the entry reading cannot say so.
	upstreamTip := upstreamTarget
	if gates.syncSkip {
		if f.metrics != nil {
			f.metrics.forgeSyncSkip.Inc()
		}
		// The gap this gate acted on, for the log line only. It no longer
		// feeds dingo_forge_tip_gap_slots: that gauge reports the
		// ledger-apply backlog now and is set once per leader check above,
		// so overwriting it here would give it a second meaning. The
		// unknown-target branch acts on the local tip's lag behind the wall
		// clock, which ledger already exports continuously as
		// dingo_tip_gap_slots; current_slot and tip_slot below carry it too.
		upstreamGap := uint64(0)
		if upstreamTip > tipSlot {
			upstreamGap = upstreamTip - tipSlot
		}
		f.logGateSkip(
			currentSlot,
			"chain syncing from peer, skipping forge",
			"current_slot", currentSlot,
			"tip_slot", tipSlot,
			"upstream_tip", upstreamTip,
			"upstream_gap_slots", upstreamGap,
		)
		return nil
	}

	if kesRefusal != nil {
		if !f.checkLeaderObserved(ctx, currentSlot) {
			f.logger.Debug(
				"forge check: not leader for slot",
				"current_slot", currentSlot,
				"tip_slot", tipSlot,
			)
			if f.metrics != nil {
				f.metrics.forgeNotLeader.Inc()
			}
			return kesRefusal.fault
		}
		f.incCouldNotForge()
		if kesRefusal.fault != nil {
			return kesRefusal.fault
		}
		f.logger.Error(kesRefusal.message, kesRefusal.attrs...)
		return nil
	}

	generation := f.creds.acquireCredentialGeneration()
	if attempt != nil {
		attempt.span.SetAttributes(
			tracing.Unsigned("forge.credential_generation", generation.id),
		)
	}
	generationReleased := false
	defer func() {
		if !generationReleased {
			generation.release()
		}
	}()
	if err := generation.validateKESPeriod(kesPeriod); err != nil {
		f.incCouldNotForge()
		f.logger.Error(
			"forge skip: credential generation became invalid before leader selection",
			"slot", currentSlot,
			"credential_generation", generation.id,
			"error", err,
		)
		return nil
	}
	// A credential rotation can land after this slot's unconditional KES
	// update. Advance the newly selected generation before leader selection as
	// well, so the replacement cannot reintroduce an older signing period.
	if err := generation.updateKESPeriod(kesPeriod); err != nil {
		f.incCouldNotForge()
		return fmt.Errorf("failed to update KES period: %w", err)
	}

	// Check if we're the leader for this slot only after the KES gate.
	isLeader := f.checkLeaderObserved(ctx, currentSlot)
	if !isLeader {
		f.logger.Debug(
			"forge check: not leader for slot",
			"current_slot", currentSlot,
			"tip_slot", tipSlot,
		)
		if f.metrics != nil {
			f.metrics.forgeNotLeader.Inc()
		}
		return nil
	}

	// Another pool this node forges for may lead the same slot. Yielding to
	// it is not a lost slot: the node's block for the slot is the other
	// pool's, so it is counted apart from missed leader slots. The winner was
	// chosen from leader VRF alone and can still refuse or fail, so this pool
	// yields only once a block of the node's own is adopted for the slot. If
	// the winner adopts none, or does not report by the slot's retry
	// deadline, this pool goes on to its own checks and forges.
	if yield, winner := f.yieldSlotSafe(currentSlot); yield {
		if f.awaitWinnerSafe(ctx, currentSlot, f.yieldWaitDeadline(currentSlot)) {
			f.logger.Info(
				"forge skip: another pool of this node leads the slot with a better tiebreaker",
				"slot", currentSlot,
				"winning_pool", winner,
			)
			if f.metrics != nil {
				f.metrics.forgeYieldedToOwnPool.Inc()
			}
			return nil
		}
		f.logger.Warn(
			"another pool of this node won the slot but adopted no block; forging it",
			"slot", currentSlot,
			"winning_pool", winner,
		)
	}

	// Every path out of here that does not adopt this node's own block is a
	// leader slot lost, whatever the refusal; counting at the exit keeps a new
	// refusal from escaping the series. Several of them return before
	// node_is_leader moves, so that counter cannot stand in for this one.
	leaderSlotMissed := true
	defer func() {
		if leaderSlotMissed && f.metrics != nil {
			f.metrics.forgeMissedLeaderSlots.Inc()
		}
	}()

	// Pre-flight the OpCert counter against the ledger's observed on-chain
	// state and the era-scoped rule block application enforces (see
	// checkOpCertSequence). This covers genesis/era context the KES-lifetime
	// gate above does not: LatestOpCertSequence advances as blocks are
	// applied (this node's own or a peer's for the same pool), so a key
	// state that was fine at startup or on an earlier slot can become stale,
	// or -- from Babbage onward -- gapped, by the time a later slot is won.
	// Checked only for the winning slot -- after the cheap leader check --
	// rather than on every KES-valid slot, since the check performs a real
	// ledger read that would otherwise run regardless of whether this pool
	// is even leader for the slot.
	if f.opCertLedgerView != nil {
		if err := f.checkOpCertSequence(currentSlot, generation); err != nil {
			f.incCouldNotForge()
			f.logger.Error(
				"forge skip: operational certificate counter is not valid for chain state",
				"slot",
				currentSlot,
				"credential_generation",
				generation.id,
				"error",
				err,
			)
			return nil
		}
	}

	// Refuse to forge while this node's local chain frontiers are unsafe.
	// The builder parents the block on the primary chain tip while the ledger --
	// which chooses and validates its transactions, supplies its protocol
	// parameters and nonce, and decided leader eligibility -- is at the
	// applied tip. More than two unapplied blocks, an excessive slot gap, an
	// equal-slot fork the ledger has not applied, or a primary chain tip behind
	// the applied tip all mean those two are different chain positions. The
	// upstream sync check above cannot catch all of them: it compares the
	// applied tip against the NETWORK with a tolerance sized for catch-up.
	// A node whose own pipeline is lagging can be inside that tolerance while
	// its ledger state and parent disagree.
	//
	// Deliberately placed AFTER the leader check. The condition persists for
	// as long as the pipeline is behind, so gating before leader selection
	// made the WARN and the counter fire on every leader check -- once a slot,
	// so once a second on a 1s-slot chain -- and made
	// dingo_forge_stale_tip_skip_total count checks rather than lost blocks,
	// overstating the damage by roughly the reciprocal of the active slot
	// coefficient. Here they record actual refusals: slots this node would
	// have forged and did not. The backlog itself is still reported on every
	// check by dingo_forge_tip_gap_slots, which is set above.
	//
	// Skip loudly rather than silently: a lost leader slot is worth a warning,
	// and an operator whose pipeline is lagging needs to see it.
	// The local block limit and K-block peer bound are independent checks.
	if staleTipReason != "" {
		// Count it as could-not-forge before anything else. This refusal runs
		// after checkLeaderSafe and before forgeNodeIsLeader.Inc(), so without
		// this the cardano-node parity counters stop balancing on a lost
		// leader slot: about_to_lead has already moved, node_is_leader never
		// will, and not_leader increments only on !isLeader. An operator
		// alerting on could_not_forge would watch a flat line while the
		// producer stopped forging -- the failure mode this gate is most
		// likely to cause. Every other post-leader-check refusal in this
		// function does the same.
		f.incCouldNotForge()
		f.countStaleTipSkip(staleTipReason)
		// applied_tip_stale is reached from two independent bounds. Log both,
		// plus which one actually fired, so a post-mortem can identify which
		// comparison refused the slot.
		staleSource := gates.staleSource()
		f.logger.Warn(
			forgeStaleTipMessage(staleTipReason),
			"reason", staleTipReason,
			"stale_source", staleSource,
			"current_slot", currentSlot,
			"tip_slot", tipSlot,
			"primary_tip_slot", primaryTip.Slot,
			"admitted_header_slot", gates.headerTip.Point.Slot,
			"admitted_header_block_number", gates.headerTip.BlockNumber,
			"eb_slot", gates.ebSlot,
			"newest_known_slot", gates.newestKnown,
			"upstream_target_slot", upstreamTarget,
			"tip_hash", hex.EncodeToString(appliedTip.Hash),
			"primary_tip_hash", hex.EncodeToString(primaryTip.Hash),
			"gap_slots", forgeGap,
			"local_apply_gap_slots", applyGap,
			"effective_gap_slots", gates.effectiveGap,
			"eb_gap_slots", gates.ebGap,
			"unapplied_blocks", gates.unappliedBlocks,
			"max_unapplied_blocks", forgeMaxUnappliedBlocks,
			"peer_height_gap_blocks", gates.peerHeightGap,
			"security_param_k", gates.securityParam,
			"applied_block_number", gates.appliedTipBlockNumber,
			"upstream_block_number", gates.upstreamBlockNumber,
			"upstream_staleness_slots", f.forgeUpstreamStalenessSlots,
			"applied_staleness_slots", f.forgeAppliedStalenessSlots,
			"eb_staleness_slots", f.forgeEbStalenessSlots,
		)
		return nil
	}

	// The credential snapshot owns its secret material, so the callback above
	// never holds a writer-blocking lease. A reload still invalidates this
	// attempt before any Leios or block-construction work begins.
	if err := generation.ensureCurrent(); err != nil {
		f.incCouldNotForge()
		f.logger.Warn(
			"forge skip: credentials changed during leader selection",
			"slot", currentSlot,
			"selected_generation", generation.id,
			"error", err,
		)
		return nil
	}
	if err := generation.validateKESPeriod(kesPeriod); err != nil {
		f.incCouldNotForge()
		f.logger.Error(
			"forge skip: credential generation became invalid during leader selection",
			"slot",
			currentSlot,
			"credential_generation",
			generation.id,
			"error",
			err,
		)
		return nil
	}

	// We are the slot leader with the same credential generation that passed
	// the pre-selection gate.
	leaderCheckedAt := time.Now()
	ctx = withForgeTrace(ctx, forgeStartTime, leaderCheckedAt)
	endPreBuild := beginForgePhase(ctx, "block.forge.pre_build")
	if f.metrics != nil {
		f.metrics.forgeNodeIsLeader.Inc()
	}

	// A rival block already occupies this leader slot. This is a slot
	// battle, not a reason to treat the slot as spent: the reference
	// implementation forges an alternative here -- same block number as the
	// rival, the rival's predecessor as parent -- and lets the leader VRF
	// and chain selection arbitrate (mkCurrentBlockContext's EQ branch).
	//
	// altBlockContext is nil for every uncontested slot, which leaves the
	// build and adoption below on their original live-tip paths.
	//
	// Unlike the rival-under-fence case in the equal-slot gate above,
	// counting the battle here does not double up with
	// LedgerState.checkSlotBattle. Reaching this point means the gate
	// found no fence covering the slot, which in turn means
	// reserveForgeSlot never ran for it, which means SlotTracker holds
	// no record of it either — the fence is written before signing and
	// RecordForgedBlock only after adoption, so a tracker record cannot
	// exist without a fence. checkSlotBattle returns early when
	// WasForgedByUs says we never forged the slot, so this is the only
	// place the battle is counted.
	if gates.appliedTipAtSlot() {
		blockCtx, ok := f.alternativeBlockContext(ctx, currentSlot)
		if !ok {
			// Nothing to build the alternative on. Record the battle
			// being declined rather than dropping the slot silently.
			if f.metrics != nil {
				f.metrics.slotBattlesTotal.Inc()
			}
			f.incCouldNotForge()
			f.logger.Warn(
				"forge skip: leader slot already holds another block and no alternative can be built",
				"current_slot",
				currentSlot,
				"tip_slot",
				tipSlot,
			)
			return nil
		}
		altBlockContext = &blockCtx
	}
	if altBlockContext != nil {
		if f.metrics != nil {
			f.metrics.slotBattlesTotal.Inc()
		}
		blockCtx := *altBlockContext
		f.logger.Info(
			"leader slot already holds another block; forging an alternative",
			"current_slot", currentSlot,
			"rival_hash", hex.EncodeToString(blockCtx.Rival.Point.Hash),
			"fork_point_slot", blockCtx.Parent.Slot,
			"block_number", blockCtx.BlockNumber,
		)
	}

	// Commit to this slot before any signing happens for it, including
	// the Leios endorser block below. The tip check above only rejects
	// slots the local chain already covers; it cannot see a slot whose
	// block was signed and diffused but never adopted, nor one that
	// survived only in a tip that has since rolled back.
	proceed, err := f.reserveForgeSlot(currentSlot)
	if err != nil {
		return err
	}
	if !proceed {
		// The fence says an earlier attempt already committed to this slot,
		// so it was counted there.
		leaderSlotMissed = false
		return nil
	}

	endLeiosPrepare := beginForgePhase(ctx, "block.forge.leios.prepare")
	leiosState := forgeLeiosState{}
	var leiosReceipt LeiosValidationReceipt
	var leiosClosure *leiosCertifiedClosure
	var leiosClosureEb lcommon.Blake2b256
	var leiosClosureEbSlot uint64
	if altBlockContext == nil {
		parentRbHash, parentEbHash, parentKnown := f.leiosParentAnnouncement(
			ctx,
			currentSlot,
		)
		leiosState = f.leiosBlockDataForSlot(
			currentSlot,
			parentRbHash,
			parentEbHash,
			parentKnown,
		)
	} else {
		f.logger.Debug(
			"leios data omitted from an equal-slot alternative",
			"slot", currentSlot,
		)
	}
	leiosBlockData := leiosState.data
	endLeiosPrepare()
	embeddedEb, embeddedEbSlot := leiosState.embeddedEb, leiosState.embeddedEbSlot
	if altBlockContext == nil && f.leiosChecker != nil {
		// The endorser block this ranking block announces must be a valid
		// extension of the state the ranking block leaves (CIP-0164): its
		// parent's state plus the certified closure it applies. Selection is
		// therefore pinned to a ledger whose tip is the parent, and rebased
		// onto the certified closure.
		endRebase := beginForgePhase(ctx, "block.forge.leios.rebase")
		basis := leiosSelectionBasis{
			parentHash: gates.primaryTip.Hash,
			slot:       currentSlot,
			receipt:    &leiosReceipt,
		}
		var rankingTransactions []MempoolTransaction
		var rankingBodies [][]byte
		basis.rankingTransactions = &rankingTransactions
		basis.rankingBlockBodies = &rankingBodies
		canAnnounce := true
		if embeddedEb != nil {
			closure, err := f.certifiedClosureForRebase(
				*embeddedEb,
				embeddedEbSlot,
			)
			if err != nil {
				f.logger.Warn(
					"leios EB announcement skipped: certified closure unavailable for mempool rebase",
					"slot",
					currentSlot,
					"eb_hash",
					embeddedEb.String(),
					"error",
					err,
				)
				canAnnounce = false
			}
			basis.closure = closure
			leiosClosure = closure
			leiosClosureEb, leiosClosureEbSlot = *embeddedEb, embeddedEbSlot
		}
		endRebase()
		if canAnnounce {
			announcement, err := f.checkAndForgeLeiosEB(
				ctx, currentSlot,
				basis,
			)
			if err != nil {
				f.logger.Warn(
					"leios endorser block production failed",
					"slot", currentSlot,
					"error", err,
				)
				if f.metrics != nil {
					f.metrics.leiosEbFailed.Inc()
				}
			} else if announcement != nil {
				leiosBlockData.Announcement = announcement
				leiosBlockData.rankingTransactions = rankingTransactions
				leiosBlockData.rankingBodies = rankingBodies
			}
		}
	}
	// Leios providers, mempool access, transaction validation, and broadcaster
	// callbacks are all pluggable. They run without credential locks; if one
	// reloads or revalidates credentials, abandon the ranking-block attempt
	// before evolving or consuming the selected snapshot.
	if err := generation.ensureCurrent(); err != nil {
		f.incCouldNotForge()
		f.logger.Warn(
			"forge skip: credentials changed during Leios processing",
			"slot", currentSlot,
			"selected_generation", generation.id,
			"error", err,
		)
		return nil
	}

	// One line per forge with every input the gates weighed, so a post-mortem
	// of an orphaned block does not have to reconstruct them from surrounding
	// chatter. Deliberately placed here, below the credential recheck above
	// rather than next to the slot-battle gate: that recheck logs
	// "forge skip: credentials changed during Leios processing" and returns,
	// and the slot reservation before it can decline the slot too, so emitting
	// earlier would leave a "forge context" line followed by a skip for the
	// same slot. From here on nothing else refuses the slot; what can still go
	// wrong is block production itself (KES period update, buildBlock,
	// self-validation, addBlockSafe), and each of those logs its own failure.
	// Info, not Debug, because it is at most one line per block this node
	// attempts to produce.
	f.logger.Info(
		"forge context",
		"current_slot", currentSlot,
		"tip_slot", tipSlot,
		"primary_tip_slot", primaryTip.Slot,
		"admitted_header_slot", gates.headerTip.Point.Slot,
		"eb_slot", gates.ebSlot,
		"newest_known_slot", gates.newestKnown,
		"upstream_target_slot", upstreamTarget,
		"gap_slots", forgeGap,
		"local_apply_gap_slots", applyGap,
		"effective_gap_slots", gates.effectiveGap,
	)

	endPreBuild()
	producingAt := time.Now()
	f.logger.Info("producing block", "slot", currentSlot)

	// One line per leader slot carrying the two intervals a lost or late
	// slot is diagnosed from: how long the leader/KES/opcert gate and the
	// Leios work took before "producing block", and how long selection
	// then ran. Reconstructing those from block timestamps after the fact
	// is the only reason the defect this fixes took a trace to find.
	//
	// Emitted from a defer so the line reports the slot's final outcome
	// rather than an intermediate one. Every path from here on either
	// adopts a block or loses the slot, and the ones that lose it late --
	// a KES period that will not advance, self-validation dropping the
	// block, AddBlock rejecting it -- used to emit nothing or, worse, a
	// line claiming the block was forged.
	forgeOutcome := forgeTimingOutcomeLost
	forgeAdopted := false
	forgeTxCount := 0
	var buildStats forgeBuildStats
	var buildDuration time.Duration
	defer func() {
		// A retried or transaction-free block is only credited with
		// saving the slot once the slot's block is on the chain. Both
		// counters used to be incremented at build time, which reported
		// a slot as saved even when self-validation dropped the block or
		// AddBlock rejected it. An aborted selection that REACHED a build
		// still lands in exactly one bucket: the block that did not make
		// it counts as lost, which is what the slot produced.
		//
		// An abort that tipGatesRefuseSlot then refuses is not one of
		// those. It never reached a build, so buildBlockForSlot returns
		// with fallbackResult empty and this vector is not touched at
		// all: the slot is accounted for on the counter of the gate that
		// refused it. requireNoFallbackCounted asserts exactly that in
		// TestForgeRefusesABuildAfterARollbackPutsTheTipBehindTheNetwork
		// and its siblings. Reporting a fallback result there would
		// credit or blame a path that never ran, and a refusal is not a
		// forge this node lost.
		if buildStats.fallbackResult != "" {
			result := buildStats.fallbackResult
			if !forgeAdopted {
				result = forgeSelectionResultLost
			}
			f.observeSelectionFallback(result)
		}
		f.logger.Info(
			"forge timing",
			"slot", currentSlot,
			"outcome", forgeOutcome,
			"adopted", forgeAdopted,
			"leader_check", leaderCheckedAt.Sub(forgeStartTime),
			"pre_build", producingAt.Sub(leaderCheckedAt),
			"build", buildDuration,
			"attempts", buildStats.attempts,
			"tx_count", forgeTxCount,
		)
	}()

	// Build the block. A ledger publication landing during transaction
	// selection invalidates the candidate; buildBlockForSlot re-selects
	// against the state that publication produced while the slot lasts,
	// instead of abandoning the slot on the first abort.
	leiosState.data = leiosBlockData
	endBuild := beginForgePhase(ctx, "block.forge.build")
	block, blockCbor, stats, err := f.buildBlockForSlot(
		ctx,
		currentSlot,
		kesPeriod,
		&leiosState,
		generation,
		gates,
		&altBlockContext,
	)
	endBuild()
	// A retry or the empty fallback may have re-resolved the payload
	// against a new parent; the embedded-endorser-block bookkeeping below
	// must follow the block that was actually built. Both halves of the
	// occurrence move together: MarkEndorserBlockEmbedded identifies an
	// endorser block by (hash, slot), so a re-resolved hash paired with
	// the slot the first attempt resolved would retire a different
	// occurrence than the one this block embedded.
	embeddedEb, embeddedEbSlot = leiosState.embeddedEb, leiosState.embeddedEbSlot
	buildStats = stats
	buildDuration = time.Since(producingAt)
	if err != nil {
		if f.sharedKESSigner && isSharedKESSlotAlreadySigned(err) {
			leaderSlotMissed = false
			forgeOutcome = forgeTimingOutcomeSharedKESYielded
			f.logger.Info(
				"forge skip: shared KES signer already signed this slot",
				"slot", currentSlot,
			)
			return nil
		}
		f.incCouldNotForge()
		if isTipGateRefusal(err) {
			// The chain moved under this slot while the forge was
			// working. The entry gates decline exactly this without
			// treating it as a failure, and so does re-applying them
			// later: there is no fault here to report up the loop, only
			// a slot that is no longer ours to take.
			f.logger.Warn(
				"forge skip: the chain moved under this slot during block production",
				"slot",
				currentSlot,
				"tip_slot",
				f.appliedTip().Slot,
				"primary_tip_slot",
				f.slotClock.PrimaryChainTip().Slot,
				"attempts",
				stats.attempts,
				"error",
				err,
			)
			return nil
		}
		return fmt.Errorf("failed to build block: %w", err)
	}
	// yieldedToIdenticalBlock settles a refused block whose identical copy
	// the chain already holds as a shared-KES yield. Like the yield to an
	// already-signed slot above, it counts no selection fallback result: the
	// producer whose copy the chain adopted counts the slot.
	yieldedToIdenticalBlock := func(refusal error) bool {
		if !f.adoptedIdenticalBlock(block, refusal) {
			return false
		}
		leaderSlotMissed = false
		forgeOutcome = forgeTimingOutcomeSharedKESYielded
		buildStats.fallbackResult = ""
		return true
	}
	forgeOutcome = forgeTimingOutcomeForged
	if buildStats.empty {
		forgeOutcome = forgeTimingOutcomeEmpty
	}
	forgeTxCount = len(block.Transactions())
	// Key material is no longer needed after the block is signed. Zeroize the
	// independently owned snapshot before invoking pluggable validation,
	// adoption, or observer callbacks.
	generation.release()
	generationReleased = true

	if err := ctx.Err(); err != nil {
		return err
	}
	// Optionally self-validate before adoption and diffusion.
	// Runs here — before success metrics and the blockForged observer — so
	// that forgeForged and RecordForgedBlock are never triggered for a block
	// that is ultimately dropped.
	if f.blockValidator != nil {
		validateStart := time.Now()
		blockHashStr := ""
		if block != nil {
			blockHashStr = hex.EncodeToString(block.Hash().Bytes())
		}
		endValidation := beginForgePhase(ctx, "block.forge.validate")
		validationErr := f.validateForgedBlockSafe(ctx, block, blockCbor)
		endValidation()
		validationDuration := time.Since(validateStart)
		if f.metrics != nil {
			f.metrics.forgeValidationDuration.Observe(
				validationDuration.Seconds(),
			)
		}
		if validationErr != nil {
			// Only a validation that reached no verdict can be the
			// identical block's doing. A verdict judges these exact bytes
			// against their parent, so the chain's identical copy is just
			// as invalid and the slot is a failed forge.
			if errors.Is(validationErr, ErrForgedBlockStateChanged) &&
				yieldedToIdenticalBlock(validationErr) {
				return nil
			}
			f.incCouldNotForge()
			if errors.Is(validationErr, ErrForgedBlockStateChanged) {
				if err := ctx.Err(); err != nil {
					return err
				}
				// No verdict was reached, so the block is dropped as
				// unverified, not as invalid: the slot is lost the way a
				// build attempt the chain moved under is.
				f.logger.Warn(
					"forge skip: ledger state kept changing during self-validation, dropping block",
					"slot",
					currentSlot,
					"hash",
					blockHashStr,
					"validation_duration",
					validationDuration,
					"error",
					validationErr,
				)
				return nil
			}
			if f.metrics != nil {
				f.metrics.forgeValidationFailed.Inc()
			}
			f.logger.Error(
				"forged block failed self-validation, dropping block",
				"slot", currentSlot,
				"hash", blockHashStr,
				"validation_duration", validationDuration,
				"error", validationErr,
			)
			return fmt.Errorf(
				"forged block self-validation failed: %w",
				validationErr,
			)
		}
		f.logger.Info(
			"forged block passed self-validation",
			"slot", currentSlot,
			"hash", blockHashStr,
			"validation_duration", validationDuration,
		)
	}
	if leiosState.data.Announcement != nil &&
		blockMayAnnounceLeiosEndorserBlock(block.Header()) &&
		f.leiosAnnouncementValidator != nil {
		endAnnouncement := beginForgePhase(
			ctx,
			"block.forge.leios.validate_announcement",
		)
		announcementCtx := ctx
		rankingMatches := blockMatchesPreparedRankingTransactions(
			block,
			leiosState.data.rankingBodies,
		)
		if leiosReceipt != nil && rankingMatches {
			announcementCtx = WithLeiosValidationReceipt(ctx, leiosReceipt)
		}
		if len(leiosState.data.rankingBodies) > 0 && rankingMatches {
			announcementCtx = WithLeiosRankingBlockTransactions(
				announcementCtx,
				leiosState.data.rankingBodies,
			)
		}
		// The endorser block was selected on the parent state rebased onto
		// the certified closure, so the announcement is validated on the
		// same state, as a peer validates it after applying the closure.
		// A rebuild that re-resolved the certificate leaves it behind.
		if leiosClosure != nil && len(leiosClosure.raw) > 0 &&
			len(block.Transactions()) == 0 && embeddedEb != nil &&
			*embeddedEb == leiosClosureEb &&
			embeddedEbSlot == leiosClosureEbSlot {
			announcementCtx = WithLeiosCertifiedClosure(
				announcementCtx, leiosClosure.raw,
			)
		}
		err := f.leiosAnnouncementValidator(announcementCtx, block.Header())
		endAnnouncement()
		if err != nil {
			if errors.Is(err, ErrLeiosAnnouncementUnavailable) {
				f.logger.Warn(
					"locally forged Leios announcement is not vote-eligible",
					"slot", currentSlot,
					"error", err,
				)
			} else {
				f.incCouldNotForge()
				if f.metrics != nil {
					f.metrics.forgeValidationFailed.Inc()
				}
				return fmt.Errorf(
					"forged Leios announcement failed validation: %w",
					err,
				)
			}
		}
	}

	// Block forged successfully
	if f.metrics != nil {
		f.metrics.forgeForged.Inc()
		f.metrics.blockSizeBytes.Observe(
			float64(len(blockCbor)),
		)
		f.metrics.blockTxCount.Observe(
			float64(len(block.Transactions())),
		)
	}

	// Adoption and diffusion cannot be undone. The node context is cancelled
	// when the ledger halts, so a forge that started before the halt must not
	// finish into a chain the ledger can no longer follow.
	if err := ctx.Err(); err != nil {
		f.logger.Warn(
			"forged block dropped: forging context cancelled before adoption",
			"slot", currentSlot,
			"hash", hex.EncodeToString(block.Hash().Bytes()),
		)
		return fmt.Errorf("forging context cancelled before adoption: %w", err)
	}

	// Attempt local adoption immediately after building and validation. Keep
	// observability callbacks out of this critical path: subscribers may be
	// slow, while the block's parent must still be the active chain tip.
	//
	// An alternative does not extend the tip, so it goes to chain selection
	// instead: it is adopted only if it beats the block already there, by
	// the same comparison a peer's competing block goes through. Losing is
	// an outcome, not a failure -- the rival keeps the slot and this block
	// is never diffused, so the observer, mempool cleanup and adoption
	// counters below must not run for it.
	if err := ctx.Err(); err != nil {
		return err
	}
	endAdopt := beginForgePhase(ctx, "block.forge.adopt")
	if altBlockContext != nil {
		adopted, addErr := f.adoptSiblingBlockSafe(ctx, block, blockCbor)
		if addErr != nil {
			if yieldedToIdenticalBlock(addErr) {
				return nil
			}
			f.incCouldNotForge()
			return fmt.Errorf(
				"failed to adopt alternative block: %w",
				addErr,
			)
		}
		if !adopted {
			f.logger.Info(
				"forged alternative lost the slot battle; the block at the tip stands",
				"slot",
				currentSlot,
				"hash",
				hex.EncodeToString(block.Hash().Bytes()),
				"rival_hash",
				hex.EncodeToString(
					altBlockContext.Rival.Point.Hash,
				),
			)
			return nil
		}
	} else if addErr := f.addBlockSafe(ctx, block, blockCbor); addErr != nil {
		if yieldedToIdenticalBlock(addErr) {
			return nil
		}
		if errors.Is(addErr, ErrForgedBlockLostSelection) {
			f.logger.Info(
				"forged block lost chain selection to the in-flight peer block; the peer block stands",
				"slot",
				currentSlot,
				"hash",
				hex.EncodeToString(block.Hash().Bytes()),
			)
			return nil
		}
		f.incCouldNotForge()
		return fmt.Errorf("failed to add block: %w", addErr)
	}
	endAdopt()
	adoptedAt := time.Now()
	forgeAdopted = true
	if attempt != nil {
		attempt.adopted = true
		tracing.ObserveHeader(
			ctx,
			"block.forge.self_adopted",
			block,
			adoptedAt,
			attribute.String(
				"forge.attempt",
				attempt.span.SpanContext().SpanID().String(),
			),
		)
	}
	leaderSlotMissed = false
	reportSlot(true)
	// End the root before publication and process its child phases afterwards.
	defer traceForgedBlock(ctx, block, currentSlot, forgeStartTime, adoptedAt)()

	// Publish only after durable acceptance. The observer republishes the
	// block on the event bus and enqueues its Leios announcement for
	// diffusion, so running it for a rejected block would advertise a
	// block this node never adopted. Build-versus-adopt stays observable
	// through forgeForged above and forgeCouldNot on the failure path.
	if f.blockForged != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					f.logger.Error(
						"blockForged observer panic",
						"panic", r,
						"stack", string(debug.Stack()),
					)
				}
			}()
			endPublish := beginForgePublication(ctx, block, forgeStartTime)
			defer endPublish()
			f.blockForged(block, blockCbor, time.Since(forgeStartTime))
		}()
	}

	// AddBlock accepted the block, so its transactions are confirmed. Remove
	// them synchronously instead of depending on an asynchronous full-pool
	// revalidation that can be invalidated by the next ledger generation.
	if f.confirmedTxs != nil {
		transactions := block.Transactions()
		hashes := make([]string, 0, len(transactions))
		for _, tx := range transactions {
			hashes = append(hashes, tx.Hash().String())
		}
		if len(hashes) > 0 {
			f.confirmedTxs.RemoveTxsConfirmedAt(block.SlotNumber(), hashes)
		}
	}

	// Block adopted onto chain
	if f.metrics != nil {
		f.metrics.forgeAdopted.Inc()
	}
	if embeddedEb != nil && f.leiosCerts != nil {
		f.leiosCerts.MarkEndorserBlockEmbedded(*embeddedEb, embeddedEbSlot)
	}

	// Record the forged block for slot battle detection
	f.slotTracker.RecordForgedBlock(
		currentSlot, block.Hash().Bytes(),
	)

	f.logger.Info("block produced successfully",
		"slot", currentSlot,
		"hash", hex.EncodeToString(block.Hash().Bytes()),
	)
	return nil
}

// leiosParentAnnouncement resolves the parent ranking block and the endorser
// block it announced. Every parent-dependent Leios selection is made against
// this answer, and the pre-build guard re-reads it to detect a chain tip that
// moved underneath that selection.
func (f *BlockForger) leiosParentAnnouncement(
	ctx context.Context,
	slot uint64,
) (
	parentRbHash lcommon.Blake2b256,
	parentHash lcommon.Blake2b256,
	ok bool,
) {
	if f.leiosParent == nil {
		return lcommon.Blake2b256{}, lcommon.Blake2b256{}, false
	}
	parentRbHash, parentHash, ok, err := f.leiosParent.ParentLeiosAnnouncement(
		ctx,
	)
	if err != nil {
		f.logger.Warn(
			"leios endorser block certificate skipped: parent announcement unavailable",
			"slot",
			slot,
			"error",
			err,
		)
		return lcommon.Blake2b256{}, lcommon.Blake2b256{}, false
	}
	if !ok {
		f.logger.Debug(
			"leios endorser block certificate skipped: parent has no announcement",
			"slot",
			slot,
		)
		return lcommon.Blake2b256{}, lcommon.Blake2b256{}, false
	}
	return parentRbHash, parentHash, true
}

func (f *BlockForger) leiosBlockDataForSlot(
	slot uint64,
	parentRbHash lcommon.Blake2b256,
	parentHash lcommon.Blake2b256,
	parentKnown bool,
) forgeLeiosState {
	if f.leiosCerts == nil || !parentKnown {
		return forgeLeiosState{}
	}
	state := forgeLeiosState{
		parentRb:    parentRbHash,
		parentEb:    parentHash,
		parentKnown: true,
	}
	eligible := f.leiosCerts.EligibleCertifiedEndorserBlocks()
	for _, eb := range eligible {
		if eb.Certificate == nil {
			continue
		}
		if eb.EndorserBlockHash != parentHash ||
			eb.Certificate.EndorserBlockHash != parentHash ||
			eb.AnnouncingRbHash != parentRbHash {
			continue
		}
		if err := f.leiosCertTiming.CheckLeiosCertificationTiming(
			eb.SlotNo,
			slot,
		); err != nil {
			f.logger.Debug(
				"leios endorser block certificate skipped: not certifiable at this slot",
				"slot",
				slot,
				"eb_slot",
				eb.SlotNo,
				"error",
				err,
			)
			continue
		}
		hash := eb.EndorserBlockHash
		f.logger.Info(
			"leios endorser block certificate selected for ranking block",
			"slot", slot,
			"eb_slot", eb.SlotNo,
			"eb_hash", eb.EndorserBlockHash.String(),
		)
		state.data = LeiosBlockData{Certificate: eb.Certificate}
		state.embeddedEb = &hash
		state.embeddedEbSlot = eb.SlotNo
		return state
	}
	return state
}

// errBlockConstraintsUnsupported reports that the configured BlockBuilder
// cannot honour the per-attempt constraints the forge loop asked for, so
// the attempt must not be made rather than made incorrectly.
var errBlockConstraintsUnsupported = errors.New(
	"block builder does not support per-attempt selection constraints",
)

// The tip gates are the decisions checkAndForgeProduction takes about a slot
// from the applied, selected-block, and admitted-header frontiers. appliedTip is the
// LEDGER-APPLIED tip: the chain state transaction selection, validation,
// protocol parameters and leader eligibility are all computed against.
// primaryTip is this node's own primary chain BLOCK tip (chain.Tip(), not
// chain.HeaderTip()), which the builder uses as the forged block's parent and
// which runs ahead of appliedTip while the ledger pipeline works through
// admitted blocks it has not applied yet. headerTip is the crypto-verified
// queued-header frontier. Block production is coherent only when no verified
// header has advanced beyond the selected parent, other than the single
// in-flight peer block headerFrontierInFlight admits.
//
// At entry the gates are decided from evidence read once, before leader
// selection. Leios endorser-block production, the KES step and each selection
// pass all run after that reading, and a retry or the fallback runs precisely
// because the primary chain tip moved during selection -- so that is the one
// window in which the local frontiers may have moved apart, and the applied
// tip alone says nothing about it. Every build attempt therefore re-reads the
// local frontiers and runs the SAME function, evaluateTipGates, through
// tipGatesRefuseSlot, so a build the entry gates would have refused cannot be
// reached by a retry or the fallback. The builder's own parent check does not
// cover this: it compares the tip for identity only.
//
// The upstream-sync gate is part of that set. It is decided from the applied
// tip too, and the applied tip can move BACKWARDS under a selection pass: a
// rollback leaves a node that was inside ForgeSyncToleranceSlots at entry
// outside it by the time the retry or the fallback builds. Deciding it once
// at entry therefore let exactly the block the gate exists to prevent reach
// the wire. It is decided against the cycle's single upstream pair, which is
// carried rather than re-read -- what changes per attempt is the tip that
// pair is measured against.
//
// Nothing downstream catches what these gates catch. Chain.AddLocalBlock
// checks only that the block's prev-hash names the tip and that its number is
// contiguous, so a block whose parent slot is not below its own is admitted
// locally and diffused to peers; the slot-order check,
// ledger.validateBlockOrder, runs later, from ledgerProcessBlock, when the
// ledger applies the block.
//
// forgeTipReading is one reading of the evidence the gates decide from.
type forgeTipReading struct {
	currentSlot           uint64
	appliedTip            ocommon.Point
	appliedTipBlockNumber uint64
	primaryTip            ocommon.Point
	primaryTipBlockNumber uint64
	headerTip             ochainsync.Tip
	unappliedBlocks       uint64
	appliedTipAncestor    bool
	securityParam         int
	safetyErr             error
	upstreamBlockNumber   uint64
	// ebSlot is the corroborated Leios endorser-block slot: proof a ranking
	// block exists at that slot, which this node can hold before the header
	// arrives. 0 when there is none, or when it lies beyond currentSlot.
	//
	// ebSlot and the upstream pair below are the cycle's evidence of the
	// NETWORK, read once at entry and carried to every build attempt rather
	// than re-read: the endorser-block source is a pluggable callback into
	// the Leios pipeline (see TestForgeRecoversPanicFromEndorserBlockSource
	// for the one-call-per-cycle contract), and LedgerState derives the
	// upstream pair from state that moves, so one forge cycle must evaluate
	// the staleness bound and the sync gate against one pair (see the
	// upstream sync gate in checkAndForgeProduction and
	// TestForgeReadsUpstreamSyncTipOncePerCycle). The local frontiers are what
	// a build attempt re-reads: they are what moves under a selection pass.
	// Carrying the pair does not freeze the verdicts it feeds -- both the
	// staleness bound and the sync gate are re-decided per attempt against
	// the freshly read applied tip.
	ebSlot uint64
	// upstreamTarget, upstreamBlockNumber, and upstreamLive come from the
	// cycle's single UpstreamSyncTip reading.
	upstreamTarget uint64
	upstreamLive   bool
}

// forgeTipGates is the tip gates' verdict on one reading, with the derived
// quantities the gates log. The three positional decisions are methods; the
// stale-tip refusal reasons are selected into staleReason.
type forgeTipGates struct {
	forgeTipReading
	tipSlot uint64
	// parentSlot is the slot of the block a forged block would actually be
	// parented on: the greater of the two tips.
	parentSlot uint64
	// applyGap is the ledger-apply backlog, primary chain tip minus applied
	// tip, 0 when the primary chain tip is not ahead.
	applyGap uint64
	// forgeGap is the network-relative backlog from the applied tip to the
	// newest selected block or admitted crypto-verified header.
	forgeGap              uint64
	headerFrontierAhead   bool
	primaryTipDiverged    bool
	primaryTipBehind      bool
	primaryTipNotAncestor bool
	// newestKnown is the most recent locally authenticated block position:
	// selected block, admitted verified header, or corroborated endorser block.
	newestKnown         uint64
	effectiveGap        uint64
	ebGap               uint64
	peerHeightGap       uint64
	upstreamStale       bool
	appliedStale        bool
	ebStale             bool
	sharedKESNoUpstream bool
	// syncSkip is the upstream-sync gate's verdict: this node is too far
	// behind the network to forge. It lives here, with the rest of the
	// gates, because it is decided from the SAME upstream pair as
	// upstreamStale and from the applied tip, and the applied tip moves
	// under a selection pass -- so a decision taken once at entry is not
	// the decision that holds when a retry or the fallback builds. See
	// upstreamSyncSkipsForge for the two states that reach it.
	syncSkip bool
	// staleReason is the stale-tip refusal reason, one of the
	// forgeStaleTipReason* values, or "" when none applies.
	staleReason string
}

// tipAheadOfSlot reports that the chain is strictly PAST the slot, measured
// against parentSlot -- the slot the forged block's parent would actually be
// at -- rather than the applied tip alone. Comparing against the applied tip
// alone misses a primary chain tip that is ahead of the slot (applied 199,
// slot 200, primary tip 201), which otherwise reaches the builder and
// produces a block whose parent sits at a LATER slot than the block itself.
//
// The comparison is strict so an EQUAL slot survives to the two decisions
// below, which distinguish a competing block at the applied tip from one only
// on the primary chain tip.
func (g forgeTipGates) tipAheadOfSlot() bool {
	return g.currentSlot < g.parentSlot
}

// appliedTipAtSlot reports that the applied tip already holds a block at the
// slot: the contested case. The entry gate can prepare an alternative when
// its explicit predecessor context is available; build retries preserve that
// context only while its rival remains at the tip.
func (g forgeTipGates) appliedTipAtSlot() bool {
	return g.currentSlot == g.tipSlot
}

// unappliedBlockAtSlot reports that the primary chain tip holds the slot and
// the applied ledger tip is still earlier. An alternative must have an
// explicit context because directly extending the primary tip at this slot
// would violate slot ordering.
func (g forgeTipGates) unappliedBlockAtSlot() bool {
	return g.currentSlot == g.parentSlot && g.parentSlot > g.tipSlot
}

// staleSource names which of the two applied_tip_stale bounds fired, for the
// log line. applied_tip_stale is reached from two independent bounds, and
// with only upstream_staleness_slots logged a wall-clock refusal reported a
// bound of 0 and no way to tell them apart.
func (g forgeTipGates) staleSource() string {
	switch {
	case g.upstreamStale && g.appliedStale:
		return "upstream+wall_clock"
	case g.upstreamStale:
		return "upstream"
	case g.appliedStale:
		return "wall_clock"
	}
	return ""
}

// readTipEvidence reads one applied-tip snapshot and its primary-chain
// relation. The network evidence -- ebSlot and the upstream sync reading --
// is left for the caller, which either takes the cycle's single reading
// (entry) or carries it forward (build attempts).
func (f *BlockForger) readTipEvidence(currentSlot uint64) forgeTipReading {
	reading := forgeTipReading{currentSlot: currentSlot}
	safetyTips, ok := f.slotClock.(ForgeSafetyTipProvider)
	if !ok {
		reading.safetyErr = errors.New(
			"slot clock does not provide forge safety tip snapshots",
		)
		return reading
	}

	appliedTipInfo, securityParam := safetyTips.ForgeTipSnapshot()
	reading.appliedTip = appliedTipInfo.Point
	reading.appliedTipBlockNumber = appliedTipInfo.BlockNumber
	reading.securityParam = securityParam
	if securityParam <= 0 {
		reading.safetyErr = errors.New(
			"security parameter K must be positive for forging",
		)
		return reading
	}

	primaryTip, headerTip, unappliedBlocks, appliedTipAncestor, err := safetyTips.PrimaryChainTipRelationAndHeader(
		appliedTipInfo.Point,
	)
	if err != nil {
		reading.safetyErr = fmt.Errorf(
			"failed to read forge safety frontier: %w",
			err,
		)
		return reading
	}
	if !tipsEqual(headerTip, primaryTip) &&
		(headerTip.BlockNumber < primaryTip.BlockNumber ||
			headerTip.Point.Slot < primaryTip.Point.Slot ||
			(len(primaryTip.Point.Hash) > 0 &&
				headerTip.BlockNumber == primaryTip.BlockNumber &&
				headerTip.Point.Slot == primaryTip.Point.Slot)) {
		reading.safetyErr = errors.New(
			"admitted header frontier does not extend the primary chain tip",
		)
		return reading
	}
	reading.primaryTip = primaryTip.Point
	reading.primaryTipBlockNumber = primaryTip.BlockNumber
	reading.headerTip = headerTip
	reading.unappliedBlocks = unappliedBlocks
	reading.appliedTipAncestor = appliedTipAncestor
	return reading
}

// readEbEvidence reads the corroborated endorser-block slot for currentSlot,
// once per forge cycle. It is folded into the primary-chain-tip view the
// gates reason about -- but never into parentSlot, since there is no block
// here to build on.
//
// Ignored when beyond the current slot -- the result stays 0 rather than
// being clamped down to currentSlot: a corroborated slot past the current one
// would mean this node's clock is behind, which is a different fault and must
// not be laundered into a forge refusal.
func (f *BlockForger) readEbEvidence(currentSlot uint64) uint64 {
	if s := f.verifiedEbSlotSafe(); s <= currentSlot {
		return s
	}
	return 0
}

// headerFrontierInFlight reports that the verified header frontier is exactly
// one block past the selected tip, at a slot the forger has reached: an
// ordinary peer block whose body is still being fetched. The leader extends
// its selected chain at the slot onset and chain selection resolves the
// resulting same-height fork, as the reference node does. A frontier further
// ahead, or at a slot not yet reached, means the node is behind the network
// or its clock is, and still refuses.
//
// The same rule gates signing (DefaultBlockBuilder.BuildBlockOnContext) and
// adoption (chain.AddLocalBlockIfHeaderCurrent, which states it
// independently because chain and forging do not import each other); keep the
// three identical. Adoption additionally hands the in-flight peer header to
// chain selection and refuses the local block when the peer is preferred.
func headerFrontierInFlight(
	tip, headerTip ochainsync.Tip,
	slot uint64,
) bool {
	return len(tip.Point.Hash) > 0 &&
		headerTip.BlockNumber == tip.BlockNumber+1 &&
		headerTip.Point.Slot > tip.Point.Slot &&
		headerTip.Point.Slot <= slot
}

// evaluateTipGates decides a slot from one reading. It is pure: the entry
// gates and every later build attempt call it with their own reading, and
// the caller acts on the verdict, so the two cannot apply different rules.
func (f *BlockForger) evaluateTipGates(r forgeTipReading) forgeTipGates {
	g := forgeTipGates{forgeTipReading: r}
	g.tipSlot = r.appliedTip.Slot
	// The builder takes the parent from the PRIMARY CHAIN TIP, so the "a
	// block already exists at this slot" decisions must consider both tips:
	// inside the tolerance a peer's block at currentSlot can already be on
	// the primary chain tip while still unapplied, and forging then would
	// parent a block for currentSlot on a tip at slot >= currentSlot -- a
	// non-increasing slot, admitted locally and broadcast to peers.
	g.parentSlot = max(g.tipSlot, r.primaryTip.Slot)
	if r.primaryTip.Slot > g.tipSlot {
		g.applyGap = r.primaryTip.Slot - g.tipSlot
	}
	// A verified header past the selected chain is refused unless it is
	// exactly one block in flight (see headerFrontierInFlight). Ahead of an
	// empty primary chain nothing is in flight: there is no selected chain
	// to extend.
	g.headerFrontierAhead = (len(r.primaryTip.Hash) == 0 &&
		len(r.headerTip.Point.Hash) > 0) ||
		((r.headerTip.BlockNumber > r.primaryTipBlockNumber ||
			r.headerTip.Point.Slot > r.primaryTip.Slot) &&
			!headerFrontierInFlight(
				ochainsync.Tip{
					Point:       r.primaryTip,
					BlockNumber: r.primaryTipBlockNumber,
				},
				r.headerTip,
				r.currentSlot,
			))
	forgeFrontierSlot := max(g.parentSlot, r.headerTip.Point.Slot)
	if forgeFrontierSlot > g.tipSlot {
		g.forgeGap = forgeFrontierSlot - g.tipSlot
	}
	// Equal-slot fork: chain selection replaced the block at the applied
	// tip's slot with a competing one at the SAME slot that the ledger has
	// not applied. The slot gap is 0, so the gap check cannot see it, while
	// the ledger state still describes the block that was replaced. Compare
	// identity, not just position.
	//
	// An empty hash on either side means genesis or an uninitialised primary
	// chain, where there is nothing to compare and a fresh node must still
	// be able to forge.
	g.primaryTipDiverged = r.primaryTip.Slot == g.tipSlot &&
		len(r.primaryTip.Hash) > 0 && len(r.appliedTip.Hash) > 0 &&
		!bytes.Equal(r.primaryTip.Hash, r.appliedTip.Hash)
	// Primary chain tip BEHIND the applied tip. applyGap cannot see this (it
	// is 0) and neither can the equal-slot hash check, so it needs its own
	// case: the ledger describes a chain position ahead of the parent the
	// builder would use, and forging would parent a block on a tip whose
	// descendants the ledger has already applied. It is a real state, not a
	// hypothetical -- the ledger reconciles it at startup by rolling its own
	// tip back to the chain tip ("ledger tip ahead of primary chain tip at
	// startup") -- so refuse while it holds. Guarded on a non-empty primary
	// chain tip hash so an uninitialised primary chain does not wedge a
	// fresh node.
	g.primaryTipBehind = len(r.primaryTip.Hash) > 0 &&
		r.primaryTip.Slot < g.tipSlot
	g.primaryTipNotAncestor = len(r.primaryTip.Hash) > 0 &&
		!r.appliedTipAncestor
	// newestKnown includes the selected block, the locally admitted and
	// crypto-verified header frontier, and corroborated endorser-block
	// evidence. Only the selected block can be used as the forged parent.
	g.newestKnown = max(forgeFrontierSlot, r.ebSlot)
	if g.newestKnown > g.tipSlot {
		g.effectiveGap = g.newestKnown - g.tipSlot
	}
	// How far the newest thing we know about trails the network's
	// corroborated target. Unlike the primary-chain-tip gap this stays
	// meaningful when header admission and ledger application stall
	// together, which is precisely when that gap reads 0 while the node is
	// many slots behind.
	//
	// There is deliberately no fallback for a live upstream that has not
	// published a target -- (0, true) from UpstreamSyncStatus, the window
	// between an active-connection switch and the new peer's first admitted
	// trusted header.
	//
	// That state REACHES this gate. The sync gate once refused every
	// slot with upstreamActive && upstreamTip == 0, so it could not; it now
	// bounds that branch by the forecast horizon instead, precisely so a
	// node at tip forges and its header ends the window. A node at tip
	// therefore arrives here with a live upstream and a zero target, and
	// what keeps this bound quiet is the upstreamTarget > newestKnown term
	// below, which a zero target cannot satisfy -- not the gate underneath.
	//
	// Filling the zero from another source would turn absent target evidence
	// into a synthetic network position and can recreate the self-sealing
	// wedge the lag bound avoids. See
	// TestUpstreamSyncStatusReachableStates for the reachable pairs and
	// TestForgeUpstreamStalenessIgnoresUnknownUpstreamTarget for this case.
	//
	// Opt-in only. newestKnown includes the locally authenticated header
	// frontier, while upstreamTarget may include a peer-advertised head within
	// the bounded Genesis window. That target is useful policy evidence but is
	// not sufficient for an always-on consensus gate.
	g.upstreamStale = f.forgeUpstreamStalenessSlots > 0 &&
		r.upstreamLive && r.upstreamTarget > g.newestKnown &&
		r.upstreamTarget-g.newestKnown > f.forgeUpstreamStalenessSlots
	// Wall-clock backstop, off unless an operator sets a bound and a live,
	// corroborated upstream target exists to establish that the node is behind.
	g.appliedStale = r.upstreamLive && r.upstreamTarget > 0 &&
		f.forgeAppliedStalenessSlots > 0 &&
		r.currentSlot > g.newestKnown &&
		r.currentSlot-g.newestKnown > f.forgeAppliedStalenessSlots
	g.sharedKESNoUpstream = f.sharedKESSigner && !r.upstreamLive
	if r.upstreamBlockNumber > r.appliedTipBlockNumber {
		g.peerHeightGap = r.upstreamBlockNumber - r.appliedTipBlockNumber
	}
	// readTipEvidence establishes securityParam > 0.
	peerHeightBound := uint64(r.securityParam) //nolint:gosec
	// How far the corroborated endorser block leads the APPLIED tip.
	// Measured against ebSlot alone rather than effectiveGap so this
	// refusal can only ever be caused by endorser-block evidence:
	// effectiveGap also carries the primary chain tip, so with a bound
	// it would label a purely local gap "eb_manifest_ahead" when no
	// endorser block was involved at all.
	if r.ebSlot > g.tipSlot {
		g.ebGap = r.ebSlot - g.tipSlot
	}
	// Opt-in only, and with its OWN bound rather than the local
	// block-against-block tolerance. See ForgeEndorserBlockStalenessSlots
	// for why sharing that number is wrong in both directions: it ties two
	// unrelated risk budgets to one knob, and it makes a monotonic,
	// never-lowered, advisory watermark into an always-on refusal that a
	// node on a chain the watermark has moved past cannot clear.
	g.ebStale = f.forgeEbStalenessSlots > 0 &&
		g.ebGap > f.forgeEbStalenessSlots
	// The upstream-sync gate, decided from the same upstream pair the
	// staleness bound above uses and from the APPLIED tip. Evaluated here
	// unconditionally; the caller acts on it in the entry gates' order, so
	// a reading that trips this and a positional gate is still counted the
	// way entry counts it.
	g.syncSkip = r.upstreamLive &&
		f.upstreamSyncSkipsForge(
			r.currentSlot,
			g.tipSlot,
			r.upstreamTarget,
			f.forecastHorizonSlots(),
		)

	switch {
	case g.sharedKESNoUpstream:
		g.staleReason = forgeStaleTipReasonSharedKESNoUpstream
	case g.primaryTipBehind:
		g.staleReason = forgeStaleTipReasonPrimaryTipBehind
	case g.primaryTipDiverged:
		g.staleReason = forgeStaleTipReasonHashDiverged
	case g.primaryTipNotAncestor:
		g.staleReason = forgeStaleTipReasonPrimaryNotAncestor
	case g.applyGap > f.forgeSyncToleranceSlots ||
		g.unappliedBlocks > forgeMaxUnappliedBlocks:
		g.staleReason = forgeStaleTipReasonBlockGap
	case g.headerFrontierAhead:
		g.staleReason = forgeStaleTipReasonHeaderFrontier
	case r.upstreamLive && g.peerHeightGap >= peerHeightBound:
		g.staleReason = forgeStaleTipReasonPeerHeightGap
	case g.ebStale:
		// Only the endorser-block evidence refuses here: the headers alone
		// looked fine, and this case is unreachable unless an operator has
		// set ForgeEndorserBlockStalenessSlots.
		g.staleReason = forgeStaleTipReasonEbManifestAhead
	case g.upstreamStale, g.appliedStale:
		g.staleReason = forgeStaleTipReasonAppliedStale
	}
	return g
}

// countStaleTipSkip counts a refusal on dingo_forge_stale_tip_skip_total for
// one of the reasons evaluateTipGates selects into staleReason. The
// pre-materialized children are used so a skip does not resolve a label.
func (f *BlockForger) countStaleTipSkip(reason string) {
	if f.metrics == nil {
		return
	}
	switch reason {
	case forgeStaleTipReasonHashDiverged:
		f.metrics.forgeStaleTipSkipHashDiverged.Inc()
	case forgeStaleTipReasonPrimaryTipBehind:
		f.metrics.forgeStaleTipSkipPrimaryTipBehind.Inc()
	case forgeStaleTipReasonPrimaryNotAncestor:
		f.metrics.forgeStaleTipSkipPrimaryNotAncestor.Inc()
	case forgeStaleTipReasonBlockGap:
		f.metrics.forgeStaleTipSkipBlockGap.Inc()
	case forgeStaleTipReasonHeaderFrontier:
		f.metrics.forgeStaleTipSkipHeaderFrontier.Inc()
	case forgeStaleTipReasonPeerHeightGap:
		f.metrics.forgeStaleTipSkipPeerHeightGap.Inc()
	case forgeStaleTipReasonAppliedStale:
		f.metrics.forgeStaleTipSkipAppliedStale.Inc()
	case forgeStaleTipReasonEbManifestAhead:
		f.metrics.forgeStaleTipSkipEbAhead.Inc()
	case forgeStaleTipReasonSharedKESNoUpstream:
		f.metrics.forgeStaleTipSkipSharedKESNoUpstream.Inc()
	}
}

// The errors tipGatesRefuseSlot returns, one per entry-gate decision. They
// are refusals, not failures: checkAndForgeProduction treats them as the skip
// the entry gates would have taken, see isTipGateRefusal.
var (
	// errChainTipAheadOfSlot reports that the parent slot -- the greater of
	// the applied tip and the primary chain tip -- moved past the slot being
	// forged. Mirrors the entry gate's tipAheadOfSlot refusal.
	//
	// The one refusal here that moves none of the three gate counters.
	// checkAndForgeProduction still records it on could_not_forge, which it
	// increments for every failed build before asking whether the failure
	// was a tip-gate refusal -- correct, because a build attempt runs after
	// the leader check. The entry gate runs before it and counts nothing;
	errChainTipAheadOfSlot = errors.New(
		"chain tip is ahead of the forged slot",
	)
	// errChainTipAtSlot reports that a rival block took the slot being
	// forged and the ledger applied it. Mirrors the entry gate's
	// appliedTipAtSlot case, which declines the slot battle rather than
	// forging an alternative.
	errChainTipAtSlot = errors.New(
		"leader slot already holds another block",
	)
	// errPrimaryTipAtSlot reports that the selected tip holds an unapplied
	// rival and no safe context is available for forging its sibling.
	errPrimaryTipAtSlot = errors.New(
		"primary chain tip holds an unapplied block at the forged slot and no safe alternative context is available",
	)
	// errTipsDisagree reports that the applied, selected-block, and admitted
	// header frontiers are unsafe for forging, or that the newest block held
	// is stale. Mirrors the entry gate's stale-tip refusal; the wrapped message
	// carries the reason.
	errTipsDisagree = errors.New(
		"forge safety frontiers disagree",
	)
	// errUpstreamSyncing reports that the applied tip fell too far behind
	// the network for this node to forge. Mirrors the entry gate's
	// upstream-sync skip, which is the one gate whose input -- the applied
	// tip -- can move backwards under a selection pass: a rollback lands a
	// node outside the tolerance it was inside at entry.
	errUpstreamSyncing = errors.New(
		"chain is syncing from peer",
	)
)

// isTipGateRefusal reports whether err is a build attempt declined by the
// tip gates, which checkAndForgeProduction skips exactly as the entry gates
// skip the same condition.
func isTipGateRefusal(err error) bool {
	return errors.Is(err, errChainTipAheadOfSlot) ||
		errors.Is(err, errChainTipAtSlot) ||
		errors.Is(err, errPrimaryTipAtSlot) ||
		errors.Is(err, errTipsDisagree) ||
		errors.Is(err, errUpstreamSyncing)
}

// tipGatesRefuseSlot re-reads the local frontiers and decides slot with the same
// function the entry gates used. For an equal-slot contest it refreshes the
// alternative context when available; other admitted readings return nil and
// refusals return one of the errors above. entry supplies the cycle's network
// evidence -- the endorser-block watermark and upstream sync reading -- which
// is not re-read; see forgeTipReading.
//
// As at entry, a tip past the slot or an unapplied rival without a safe
// context is refused first. A viable sibling context still has to pass the
// sync and stale-tip gates. An applied rival is considered after those gates,
// so an applied tip on a divergent primary chain is counted as stale.
//
// The ownership and fence checks run at entry and the fence is reserved
// before any build attempt. A rival that arrives during an attempt can be
// contested under this attempt's existing reservation.
func (f *BlockForger) tipGatesRefuseSlot(
	ctx context.Context,
	slot uint64,
	entry forgeTipGates,
	blockCtx **BlockContext,
	slotBattleCounted *bool,
) error {
	if blockCtx == nil || slotBattleCounted == nil {
		return errors.New("forge slot context is nil")
	}
	if f.slotClock == nil {
		return nil
	}
	*blockCtx = nil
	reading := f.readTipEvidence(slot)
	if reading.safetyErr != nil {
		return reading.safetyErr
	}
	reading.ebSlot = entry.ebSlot
	reading.upstreamTarget = entry.upstreamTarget
	reading.upstreamBlockNumber = entry.upstreamBlockNumber
	reading.upstreamLive = entry.upstreamLive
	gates := f.evaluateTipGates(reading)
	if gates.tipAheadOfSlot() {
		return fmt.Errorf(
			"%w: parent slot %d (applied tip %d, primary chain tip %d), forged slot %d",
			errChainTipAheadOfSlot,
			gates.parentSlot,
			gates.tipSlot,
			gates.primaryTip.Slot,
			slot,
		)
	}
	if gates.unappliedBlockAtSlot() {
		alternative, ok := f.unappliedAlternativeContext(ctx, gates)
		if !ok {
			if f.metrics != nil {
				f.metrics.forgeStaleTipSkipUnappliedRival.Inc()
			}
			return fmt.Errorf(
				"%w: primary chain tip slot %d, applied tip slot %d",
				errPrimaryTipAtSlot,
				gates.primaryTip.Slot,
				gates.tipSlot,
			)
		}
		*blockCtx = &alternative
	}
	switch {
	case gates.syncSkip:
		// The upstream pair is the cycle's, but the applied tip it is
		// measured against is this attempt's. A rollback during selection
		// puts a node that was inside the tolerance at entry outside it
		// now, and building on that reading is the very thing the gate
		// exists to stop: a block forged from a view the network has
		// already moved past.
		if f.metrics != nil {
			f.metrics.forgeSyncSkip.Inc()
		}
		upstreamGap := uint64(0)
		if gates.upstreamTarget > gates.tipSlot {
			upstreamGap = gates.upstreamTarget - gates.tipSlot
		}
		return fmt.Errorf(
			"%w: applied tip %d, upstream tip %d, gap %d slots, tolerance %d",
			errUpstreamSyncing,
			gates.tipSlot,
			gates.upstreamTarget,
			upstreamGap,
			f.forgeSyncToleranceSlots,
		)
	case gates.staleReason != "":
		f.countStaleTipSkip(gates.staleReason)
		return fmt.Errorf(
			"%w: %s (applied tip %d %s, primary chain tip %d %s, admitted header %d %s, gap %d slots, local apply gap %d slots, unapplied blocks %d, maximum %d, peer height gap %d, K %d, stale source %q)",
			errTipsDisagree,
			gates.staleReason,
			gates.tipSlot,
			hex.EncodeToString(gates.appliedTip.Hash),
			gates.primaryTip.Slot,
			hex.EncodeToString(gates.primaryTip.Hash),
			gates.headerTip.Point.Slot,
			hex.EncodeToString(gates.headerTip.Point.Hash),
			gates.forgeGap,
			gates.applyGap,
			gates.unappliedBlocks,
			forgeMaxUnappliedBlocks,
			gates.peerHeightGap,
			gates.securityParam,
			gates.staleSource(),
		)
	case gates.appliedTipAtSlot():
		// Re-resolve the explicit context for the rival currently at the
		// tip. The entry gate may have seen a different tip, or this may be
		// the first contest during this forge cycle.
		context, ok := f.alternativeBlockContext(ctx, slot)
		if !ok {
			if !*slotBattleCounted && f.metrics != nil {
				f.metrics.slotBattlesTotal.Inc()
			}
			*slotBattleCounted = true
			return fmt.Errorf(
				"%w: tip slot %d and no alternative context is available",
				errChainTipAtSlot,
				gates.tipSlot,
			)
		}
		*blockCtx = &context
	}
	if *blockCtx != nil && !*slotBattleCounted {
		if f.metrics != nil {
			f.metrics.slotBattlesTotal.Inc()
		}
		*slotBattleCounted = true
	}
	return nil
}

// forgeLeiosState is the Leios payload a slot's ranking block is being
// built with, together with the parent it was resolved against.
//
// Every field here is parent-dependent. leiosBlockDataForSlot matches a
// certified endorser block against the parent ranking block's own
// announcement, and the announcement names an endorser block this node
// selected against that same parent's certified closure. A retry that
// re-reads the chain tip therefore cannot reuse any of it: the block would
// commit to a certificate that belongs to a different parent, or announce
// an endorser block whose exclusion set no longer holds.
type forgeLeiosState struct {
	data           LeiosBlockData
	embeddedEb     *lcommon.Blake2b256
	embeddedEbSlot uint64
	// parentRb and parentEb are the announcement identity that data was
	// resolved against; parentKnown is false when it could not be read.
	parentRb    lcommon.Blake2b256
	parentEb    lcommon.Blake2b256
	parentKnown bool
}

// refreshLeiosForParent re-resolves state against the current parent when
// the parent has moved since state was resolved.
//
// The announcement is deliberately not carried across a parent change and
// no replacement is forged. The endorser block it names was selected
// against the previous parent's certified closure and has already been
// broadcast; announcing it under a different parent would commit the block
// to an exclusion set that no longer holds, and forging a second endorser
// block would put two of them on the wire for one slot. A ranking block
// with no announcement is valid, so dropping it costs this slot's endorser
// block rather than the slot itself.
func (f *BlockForger) refreshLeiosForParent(ctx context.Context,
	slot uint64,
	state *forgeLeiosState,
) {
	parentRbHash, parentEbHash, parentKnown := f.leiosParentAnnouncement(
		ctx,
		slot,
	)
	refreshed := f.leiosBlockDataForSlot(
		slot,
		parentRbHash,
		parentEbHash,
		parentKnown,
	)
	if refreshed.parentKnown == state.parentKnown &&
		refreshed.parentRb == state.parentRb &&
		refreshed.parentEb == state.parentEb {
		// Same parent: everything already resolved still belongs to this
		// block, including an announcement this slot forged.
		return
	}
	f.logger.Warn(
		"leios payload re-resolved: the parent changed during block assembly",
		"slot", slot,
		"had_certificate", state.data.Certificate != nil,
		"had_announcement", state.data.Announcement != nil,
		"now_has_certificate", refreshed.data.Certificate != nil,
	)
	*state = refreshed
}

// isRetriableSelectionError reports whether err means the chain moved
// underneath transaction selection rather than that the block could not be
// built at all. Both sentinels describe the same event -- a ledger
// publication landing mid-selection -- observed from the validation session
// (the pinned generation moved) and from the chain tip (a new parent). The
// correct response to either is to select again against the state that
// publication produced, which is what the block should have been built on.
func isRetriableSelectionError(err error) bool {
	return errors.Is(err, errTxValidationSnapshotChanged) ||
		errors.Is(err, errParentChangedDuringBuild)
}

// forgeBuildStats records how a slot's block was obtained.
type forgeBuildStats struct {
	// attempts counts full build attempts made for the slot.
	attempts int
	// aborted is set once an attempt was rejected because the chain moved
	// during selection. Only then does the slot's outcome count as a
	// selection fallback.
	aborted bool
	// empty is set when the block was produced by the transaction-free
	// fallback rather than by a completed selection pass.
	empty bool
	// fallbackResult is the dingo_forge_selection_fallback_total label
	// this slot has earned, held rather than counted. A retried or
	// transaction-free block only saves the slot if it reaches the chain,
	// so the caller counts it once adoption has succeeded and counts the
	// slot lost otherwise. Empty when selection completed on the first
	// attempt, and when the fallback build itself failed -- that path is
	// already counted where it happens, because no adoption follows it --
	// except that a build refused because a shared KES signer already signed
	// the slot is a yield to the signing producer and is counted nowhere. A
	// refused block whose identical copy the chain holds is the same yield,
	// so the caller clears its result.
	fallbackResult string
}

// observeSelectionFallback records how a slot whose selection was aborted
// ended. Safe to call when metrics are nil.
func (f *BlockForger) observeSelectionFallback(result string) {
	if f.metrics != nil {
		f.metrics.forgeSelectionFallback.WithLabelValues(result).Inc()
	}
}

// slotEnd returns the instant the slot being forged ends. ok is false when
// the slot clock cannot answer, which disables every budget derived from it
// rather than guessing at one.
func (f *BlockForger) slotEnd(slot uint64) (time.Time, bool) {
	if f.slotClock == nil {
		return time.Time{}, false
	}
	clockSlot, err := f.slotClock.CurrentSlot()
	if err != nil {
		return time.Time{}, false
	}
	if clockSlot != slot {
		// The wall clock has already left the slot being forged, so
		// NextSlotTime describes a later slot's boundary and would
		// hand this forge a budget it does not have. Anchor to the
		// slot actually being built for: none of it remains.
		return f.now(), true
	}
	slotEnd, err := f.slotClock.NextSlotTime()
	if err != nil || slotEnd.IsZero() {
		return time.Time{}, false
	}
	return slotEnd, true
}

// slotRetryDeadline returns the instant past which starting another
// selection attempt for slot is not worth it, the end of the slot less
// ForgeSelectionRetryMargin.
//
// This decides only whether to retry. It never shortens a pass, so it
// cannot change how full a block gets.
func (f *BlockForger) slotRetryDeadline(slot uint64) (time.Time, bool) {
	end, ok := f.slotEnd(slot)
	if !ok {
		return time.Time{}, false
	}
	return end.Add(-f.forgeSelectionRetryMargin), true
}

// slotSelectionDeadline returns the instant transaction selection must stop
// at, the end of the slot less ForgeSelectionDeadlineMargin. ok is false
// when that margin is unset, which is the default: truncating a pass trades
// block fullness for finishing inside the slot, and an operator asks for
// that trade rather than inheriting it from the retry bound.
func (f *BlockForger) slotSelectionDeadline(slot uint64) (time.Time, bool) {
	if f.forgeSelectionDeadlineMargin <= 0 {
		return time.Time{}, false
	}
	end, ok := f.slotEnd(slot)
	if !ok {
		return time.Time{}, false
	}
	return end.Add(-f.forgeSelectionDeadlineMargin), true
}

// buildBlockForSlot builds the block for slot, re-running transaction
// selection when a concurrent ledger publication or chain-tip move
// invalidated the candidate and enough of the slot remains to try again.
//
// The retry is bounded twice over: by the slot deadline, because a block
// finished after its slot has passed helps nobody, and by an attempt cap,
// because a producer applying a burst of peer blocks can invalidate
// selection repeatedly and must still reach the fallback. After a stale
// snapshot the next attempt waits for the ledger to settle, so the cap counts
// ledger publications rather than passes made while one is still in flight.
//
// entry is the tip gates' verdict from the start of this forge cycle. Every
// attempt re-reads the local frontiers and decides the slot again with the same
// function; entry supplies the inputs that are read once per cycle, the
// endorser-block watermark and the upstream sync reading.
func (f *BlockForger) buildBlockForSlot(
	ctx context.Context,
	slot uint64,
	kesPeriod uint64,
	leiosState *forgeLeiosState,
	generation *credentialGeneration,
	entry forgeTipGates,
	blockCtx **BlockContext,
) (ledger.Block, []byte, forgeBuildStats, error) {
	var stats forgeBuildStats
	if blockCtx == nil {
		return nil, nil, stats, errors.New("forge slot context is nil")
	}
	slotBattleCounted := *blockCtx != nil
	leiosOmittedForAlternative := slotBattleCounted
	refreshLeiosForBuild := func() {
		if *blockCtx != nil {
			*leiosState = forgeLeiosState{}
			leiosOmittedForAlternative = true
			return
		}
		if leiosOmittedForAlternative {
			// A retry can move from an alternative back to the live tip.
			// Resolve certificates for that parent, but do not forge a
			// second endorser block for this slot.
			parentRbHash, parentEbHash, parentKnown := f.leiosParentAnnouncement(
				ctx,
				slot,
			)
			*leiosState = f.leiosBlockDataForSlot(
				slot,
				parentRbHash,
				parentEbHash,
				parentKnown,
			)
			leiosOmittedForAlternative = false
			return
		}
		if stats.attempts > 0 ||
			leiosState.data.Certificate != nil ||
			leiosState.data.Announcement != nil {
			f.refreshLeiosForParent(ctx, slot, leiosState)
		}
	}
	// Two budgets, deliberately separate. The retry deadline decides
	// whether another attempt is worth starting; the selection deadline
	// truncates a pass and is off unless configured, because that one
	// changes how full blocks get.
	deadline, haveDeadline := f.slotRetryDeadline(slot)
	selectionDeadline, haveSelectionDeadline := f.slotSelectionDeadline(slot)
	// selectionConstraints bounds each attempt's selection pass by the
	// selection deadline. When the slot is already over the bound is
	// dropped: truncating the block would cost transactions without buying
	// back any of the slot, and the in-loop snapshot check still limits the
	// work a doomed pass can waste.
	selectionConstraints := func() blockSelectionConstraints {
		if !haveSelectionDeadline ||
			!f.now().Before(selectionDeadline) {
			return blockSelectionConstraints{}
		}
		return blockSelectionConstraints{
			deadline: selectionDeadline,
			now:      f.now,
		}
	}
	// lost is the end of the ladder for an attempt whose selection was
	// aborted by the chain moving: try a transaction-free block before
	// giving the slot up. The leader check and the forge-slot fence have
	// both passed by now; the tip gates are re-applied below, because the
	// builder's own parent check compares the tip for identity only.
	lost := func(err error) (ledger.Block, []byte, forgeBuildStats, error) {
		if !stats.aborted {
			return nil, nil, stats, err
		}
		// The fallback is a fresh build, so the tip gates that admitted
		// the slot at entry have to admit it again now. Selection was
		// aborted by the primary chain tip moving, which makes this the
		// one reading guaranteed to have gone stale; building anyway
		// would sign a block the entry gates would have refused.
		if tipErr := f.tipGatesRefuseSlot(
			ctx,
			slot,
			entry,
			blockCtx,
			&slotBattleCounted,
		); tipErr != nil {
			f.logger.Warn(
				"leader slot lost: the chain moved under the slot before the transaction-free fallback",
				"slot",
				slot,
				"attempts",
				stats.attempts,
				"selection_error",
				err,
				"error",
				tipErr,
			)
			return nil, nil, stats, fmt.Errorf(
				"%w; the slot was superseded before the transaction-free fallback: %w",
				err,
				tipErr,
			)
		}
		stats.attempts++
		// The fallback is a fresh build against whatever the chain tip
		// is now, so its Leios payload has to be resolved against that
		// parent too.
		refreshLeiosForBuild()
		// The prepared ranking prefix and its announcement are carried
		// into the fallback unchanged: the builder keeps the announcement
		// only when the whole prefix fits the block, and drops it
		// otherwise. A parent change has already cleared both above.
		block, blockCbor, emptyErr := f.buildBlock(ctx,
			slot,
			kesPeriod,
			leiosState.data,
			generation,
			blockSelectionConstraints{emptyBody: true},
			*blockCtx,
		)
		if emptyErr != nil {
			if f.sharedKESSigner &&
				isSharedKESSlotAlreadySigned(emptyErr) {
				return nil, nil, stats, emptyErr
			}
			f.observeSelectionFallback(forgeSelectionResultLost)
			f.logger.Error(
				"leader slot lost: selection was aborted and no empty block could be built",
				"slot",
				slot,
				"attempts",
				stats.attempts,
				"selection_error",
				err,
				"error",
				emptyErr,
			)
			// Report both halves of the failure. The selection
			// abort explains why the fallback was reached, but it
			// is the fallback's own error that explains why the
			// slot produced nothing -- an embedder's BlockBuilder
			// rejecting the empty-body constraint, say, or missing
			// key material. Returning only the selection error
			// leaves the caller's errors.Is/As blind to the actual
			// cause and points whoever reads it at the mempool.
			return nil, nil, stats, fmt.Errorf(
				"%w; the transaction-free fallback also failed: %w",
				err,
				emptyErr,
			)
		}
		stats.empty = true
		stats.fallbackResult = forgeSelectionResultEmpty
		f.logger.Warn(
			"forging a transaction-free block: selection could not complete inside the slot",
			"slot",
			slot,
			"attempts",
			stats.attempts,
			"selection_error",
			err,
		)
		return block, blockCbor, stats, nil
	}
	// The first attempt needs the same guarantee the retries below get. The
	// Leios payload was resolved before this slot's endorser-block production
	// and the KES step, and the chain tip can move across that work, so the
	// first build is no more entitled to reuse it than a retry is.
	//
	// capped counts the attempts the retry cap governs. A stale pass the
	// forger waited out is not one of them: the ledger can signal settled
	// more than once for one block apply (its publication precedes the end
	// of the durable transition), each wake costs one pass, and those
	// passes are bounded by the slot's retry deadline instead.
	capped := 0
	for {
		// Re-apply the entry tip gates before every attempt, including
		// the first: the reading that cleared them happened before leader
		// selection, and Leios production, the KES step and each
		// preceding selection pass all run inside the window a peer block
		// can land in -- on either tip.
		if tipErr := f.tipGatesRefuseSlot(
			ctx,
			slot,
			entry,
			blockCtx,
			&slotBattleCounted,
		); tipErr != nil {
			return nil, nil, stats, tipErr
		}
		refreshLeiosForBuild()
		// Taken before the attempt, so a ledger transition that ends
		// while this pass runs still wakes the wait below.
		settled := f.txValidationSettledChan()
		stats.attempts++
		capped++
		block, blockCbor, err := f.buildBlock(ctx,
			slot,
			kesPeriod,
			leiosState.data,
			generation,
			selectionConstraints(),
			*blockCtx,
		)
		if err == nil {
			if stats.aborted {
				stats.fallbackResult = forgeSelectionResultRetried
				f.logger.Info(
					"block transactions re-selected after the chain moved mid-selection",
					"slot",
					slot,
					"attempts",
					stats.attempts,
				)
			}
			return block, blockCbor, stats, nil
		}
		if !isRetriableSelectionError(err) {
			return lost(err)
		}
		stats.aborted = true
		waitable := settled != nil &&
			errors.Is(err, errTxValidationSnapshotChanged)
		if waitable {
			capped--
		}
		if capped > f.forgeSelectionMaxRetries {
			f.logger.Warn(
				"forge selection retry cap reached",
				"slot", slot,
				"attempts", stats.attempts,
				"error", err,
			)
			return lost(err)
		}
		if !haveDeadline {
			f.logger.Warn(
				"forge selection aborted and the slot clock cannot bound a retry",
				"slot",
				slot,
				"error",
				err,
			)
			return lost(err)
		}
		remaining := deadline.Sub(f.now())
		if remaining <= 0 {
			f.logger.Warn(
				"forge selection aborted with no slot time left to re-select",
				"slot", slot,
				"attempts", stats.attempts,
				"error", err,
			)
			return lost(err)
		}
		f.logger.Warn(
			"forge selection aborted by a concurrent ledger publication, re-selecting",
			"slot",
			slot,
			"attempt",
			stats.attempts,
			"slot_remaining",
			remaining,
			"error",
			err,
		)
		// A stale snapshot means a ledger publication or durable
		// transition is in flight, and every pass started before it ends
		// is stale from its first transaction. Retrying at once spends
		// the whole retry cap in a few milliseconds, so wait for the
		// ledger to settle, bounded by the slot's retry deadline.
		if waitable {
			timer := time.NewTimer(remaining)
			select {
			case <-settled:
				timer.Stop()
			case <-timer.C:
				f.logger.Warn(
					"forge selection aborted and the ledger did not settle before the slot's retry deadline",
					"slot", slot,
					"attempts", stats.attempts,
					"error", err,
				)
				return lost(err)
			case <-ctx.Done():
				timer.Stop()
				return nil, nil, stats, ctx.Err()
			}
		}
		// The next iteration re-reads the tip gates, refreshes an
		// alternative context if needed, and then resolves Leios data for
		// the parent that will actually be used.
	}
}

// txValidationSettledChan returns the block builder's settled channel, or nil
// when the builder cannot report one and a retry has nothing to wait on.
func (f *BlockForger) txValidationSettledChan() <-chan struct{} {
	settler, ok := f.blockBuilder.(txValidationSettler)
	if !ok {
		return nil
	}
	return settler.TxValidationSettledChan()
}

func (f *BlockForger) buildBlock(ctx context.Context,
	slot uint64,
	kesPeriod uint64,
	leiosData LeiosBlockData,
	generation *credentialGeneration,
	constraints blockSelectionConstraints,
	blockCtx *BlockContext,
) (retBlock ledger.Block, retCbor []byte, retErr error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	attempt := forgeAttemptFrom(ctx)
	var signedCount uint64
	if attempt != nil {
		signedCount = attempt.signedCount
		attempt.buildCount++
		end := beginForgePhase(ctx, "block.forge.build_pass")
		defer func() {
			end(tracing.Unsigned("forge.build_pass", attempt.buildCount),
				attribute.Bool("forge.empty_body", constraints.emptyBody),
				attribute.Bool("forge.explicit_context", blockCtx != nil),
				attribute.Bool("forge.phase.failed", retErr != nil))
		}()
	}
	var (
		block     ledger.Block
		blockCbor []byte
		err       error
	)
	if generationBuilder, ok := f.blockBuilder.(credentialGenerationBlockBuilder); ok {
		block, blockCbor, err = generationBuilder.buildBlockWithCredentialGeneration(
			ctx,
			slot,
			kesPeriod,
			leiosData,
			generation,
			constraints,
			blockCtx,
		)
	} else if blockCtx != nil {
		// Only reachable for a custom builder, and only when the forger has
		// already confirmed it implements AlternativeBlockBuilder before
		// committing to the contested slot.
		altBuilder, ok := f.blockBuilder.(AlternativeBlockBuilder)
		if !ok {
			return nil, nil, errors.New(
				"an explicit block context requires an AlternativeBlockBuilder",
			)
		}
		block, blockCbor, err = altBuilder.BuildBlockOnContext(ctx,
			slot,
			kesPeriod,
			leiosData,
			*blockCtx,
		)
	} else if constraints.emptyBody {
		// Only the package-private builder path carries per-attempt
		// constraints. An embedder-supplied BlockBuilder cannot be told
		// to drop its transactions, so the slot is reported lost rather
		// than forged from a full mempool under a constraint that was
		// silently ignored. A selection deadline is advisory by
		// comparison -- ignoring it just leaves the pass unbounded, as
		// it has always been -- so it does not disqualify a builder.
		return nil, nil, errBlockConstraintsUnsupported
	} else if leiosData.empty() {
		block, blockCbor, err = f.blockBuilder.BuildBlock(ctx, slot, kesPeriod)
	} else {
		leiosBuilder, ok := f.blockBuilder.(LeiosBlockBuilder)
		if !ok {
			return nil, nil, errors.New(
				"leios block data requires a LeiosBlockBuilder",
			)
		}
		block, blockCbor, err = leiosBuilder.BuildBlockWithLeios(ctx,
			slot,
			kesPeriod,
			leiosData,
		)
	}
	if err != nil {
		return nil, nil, err
	}
	if attempt != nil && block != nil && attempt.signedCount == signedCount {
		recordSignedCandidate(ctx, block, len(blockCbor), time.Time{})
	}
	// Custom builders cannot consume the package-private immutable snapshot.
	// Reject their output (and any default-builder output racing a callback
	// reload) if the selected owner generation changed while the callback ran.
	if err := generation.ensureCurrent(); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return block, blockCbor, nil
}

func blockMatchesPreparedRankingTransactions(
	block ledger.Block,
	prepared [][]byte,
) bool {
	if block == nil || len(block.Transactions()) != len(prepared) {
		return false
	}
	for i, tx := range block.Transactions() {
		if tx == nil {
			return false
		}
		raw, err := leiosBlockTransactionCbor(tx.Cbor())
		if err != nil || !bytes.Equal(raw, prepared[i]) {
			return false
		}
	}
	return true
}

func blockMayAnnounceLeiosEndorserBlock(header ledger.BlockHeader) bool {
	announcer, ok := header.(interface {
		LeiosAnnouncement() (lcommon.Blake2b256, uint64, bool)
	})
	if !ok {
		// Custom builders may use an opaque header while supplying their own
		// announcement validator. Preserve that contract; only a header that
		// can explicitly report omission suppresses validation.
		return true
	}
	_, _, announced := announcer.LeiosAnnouncement()
	return announced
}

// incCouldNotForge increments Forge_could_not_forge. Safe to call
// when metrics are nil.
// reserveForgeSlot enforces the duplicate-slot fence for slot and, when
// the slot is usable, records it durably before the caller signs
// anything for it.
//
// It reports whether forging may proceed. A slot at or below the fence is
// refused (false, nil): the node has already committed to that slot, and
// a second block for it would equivocate against a first that may already
// have reached peers. A fence that cannot be persisted fails the forge
// (false, err) rather than signing unprotected.
func (f *BlockForger) reserveForgeSlot(slot uint64) (bool, error) {
	if f.fenceLoaded && slot <= f.lastForgedSlot {
		if f.metrics != nil {
			f.metrics.forgeFenceBlocked.Inc()
		}
		f.logger.Warn(
			"forge skip: slot at or below last-forged-slot fence",
			"current_slot", slot,
			"last_forged_slot", f.lastForgedSlot,
		)
		return false, nil
	}
	if f.fenceStore != nil {
		if err := f.fenceStore.StoreLastForgedSlot(slot); err != nil {
			f.incCouldNotForge()
			return false, fmt.Errorf(
				"failed to persist forge fence for slot %d: %w",
				slot,
				err,
			)
		}
	}
	f.lastForgedSlot = slot
	f.fenceLoaded = true
	return true, nil
}

// tipOwnership is the outcome of comparing the block sitting at the
// chain tip against the block this node forged for a given slot.
type tipOwnership int

const (
	// tipOwnershipUnknown means the comparison could not be made: no
	// recorded hash for the slot, a slot clock that cannot report a tip
	// hash, an empty hash on either side, or a tip that moved between
	// the two reads. The caller must fall back to the fence.
	tipOwnershipUnknown tipOwnership = iota
	// tipOwnershipOurs means the tip block is byte-for-byte the block
	// this node forged for the slot.
	tipOwnershipOurs
	// tipOwnershipRival means the tip holds a different block for a slot
	// this node forged for: a slot battle this node lost.
	tipOwnershipRival
)

// tipBlockOwnership reports whether the block at the chain tip for slot
// is the one this node forged, a rival's, or indeterminate, together
// with the two hashes it compared (nil when indeterminate).
//
// This is identity rather than bookkeeping. SlotTracker already records
// the hash of every block this node forged and adopted, so comparing it
// against the hash at the tip distinguishes "we re-entered our own slot"
// from "we lost this slot to a rival". The forge fence cannot make that
// distinction: it is a high-water mark over slots this node committed
// to, so it reports both cases identically, and it is durable only
// through a ForgeFenceStore, so where none is wired (see fenceStore
// above) it can be silent about a slot this node demonstrably forged.
//
// The fence is not replaced by this, and the caller must keep consulting
// it. It covers the window the tracker cannot: reserveForgeSlot writes
// the fence *before* the header for a slot is signed, while
// RecordForgedBlock runs only after adoption, so between those two
// points the slot is already ours but has no recorded hash yet. More
// importantly, a fence that covers the slot forbids forging even when
// this function answers tipOwnershipRival — losing a slot battle is not
// a licence to sign a second block for a slot whose first block may
// already have reached peers.
//
// Neither signal survives a process restart on its own: the tracker is
// in-memory, and the fence is durable only through a store.
//
// The result can only choose between skipping quietly and skipping
// loudly; no branch of the equal-slot gate forges, so a wrong answer
// here cannot produce a block.
//
// The tip is read once, not twice: ChainTip contracts for slot and hash
// from a single snapshot, so this no longer compares a hash taken from
// one tip against a slot taken from another.
func (f *BlockForger) tipBlockOwnership(
	slot uint64,
) (tipOwnership, []byte, []byte) {
	if f.slotTracker == nil {
		return tipOwnershipUnknown, nil, nil
	}
	forgedHash, ok := f.slotTracker.WasForgedByUs(slot)
	if !ok || len(forgedHash) == 0 {
		return tipOwnershipUnknown, nil, nil
	}
	// The caller's tipSlot was sampled at the top of the forge cycle and the
	// chain can move underneath it, so the tip is re-read here and nothing is
	// concluded unless it still sits at the slot being decided.
	//
	// Slot and hash come from this ONE call because SlotClockProvider
	// requires ChainTip to answer both from a single snapshot. That closes
	// the window rather than narrowing it: the pair cannot straddle two
	// different tips, so the hash compared below is by construction the hash
	// of the block at tip.Slot, and a tip that moves mid-cycle can no longer
	// have one block's hash judged against another block's slot.
	tip := f.appliedTip()
	if tip.Slot != slot || len(tip.Hash) == 0 {
		return tipOwnershipUnknown, nil, nil
	}
	if bytes.Equal(tip.Hash, forgedHash) {
		return tipOwnershipOurs, forgedHash, tip.Hash
	}
	return tipOwnershipRival, forgedHash, tip.Hash
}

// unappliedTipOwnership decides whether the block sitting at the PRIMARY
// chain tip for slot is one this node forged, without reading the applied
// tip. tipBlockOwnership cannot answer that question for an unapplied block:
// it compares SlotTracker against ChainTipHash(), the applied tip, which for
// every caller of this helper names an earlier block, so it returns
// tipOwnershipUnknown. Callers must therefore pass the primary chain tip's
// hash, and may only call this where that tip is known to sit at slot.
//
// The hash comparison is the strong signal. When it cannot be made -- no
// tracked hash for the slot, or an empty hash on either side -- the forge
// fence is the weaker fallback the equal-applied-tip branch already uses: it
// records the slots this node committed to without saying which block won, so
// it can call a lost slot battle ours. That direction is deliberate; it
// under-reports a loss rather than reporting a block we produced as lost.
func (f *BlockForger) unappliedTipOwnership(
	slot uint64,
	tipHash []byte,
) (tipOwnership, string) {
	if f.slotTracker != nil && len(tipHash) > 0 {
		forgedHash, ok := f.slotTracker.WasForgedByUs(slot)
		if ok && len(forgedHash) > 0 {
			if bytes.Equal(forgedHash, tipHash) {
				return tipOwnershipOurs, "forged_block_hash"
			}
			return tipOwnershipRival, "forged_block_hash"
		}
	}
	if f.fenceLoaded && slot <= f.lastForgedSlot {
		return tipOwnershipOurs, "forge_fence"
	}
	return tipOwnershipUnknown, ""
}

func (f *BlockForger) incCouldNotForge() {
	if f.metrics != nil {
		f.metrics.forgeCouldNot.Inc()
	}
}

// checkOpCertSequence resolves the era in effect for slot and validates the
// generation's OpCert counter against the ledger's on-chain observed value
// using that era's rule (validateOpCertSequence). Called only when
// f.opCertLedgerView is set; NewBlockForger guarantees f.eraParams is then
// also non-nil.
func (f *BlockForger) checkOpCertSequence(
	slot uint64,
	generation *credentialGeneration,
) error {
	opCert := generation.opCert()
	if opCert == nil {
		return errors.New("operational certificate not loaded")
	}
	credsPoolID := f.creds.GetPoolID()
	var poolID [28]byte
	copy(poolID[:], credsPoolID[:])
	stored, found, err := f.opCertLedgerView.LatestOpCertSequence(poolID)
	if err != nil {
		return fmt.Errorf("opcert sequence lookup: %w", err)
	}
	pparams := f.eraParams.ProtocolParamsForSlot(slot)
	if pparams == nil {
		return fmt.Errorf(
			"protocol parameters unavailable for slot %d",
			slot,
		)
	}
	// extractPParamsLimits also rejects a typed-nil pointer of a known
	// era's type stored in this interface, which the plain nil check above
	// cannot see (see its doc comment in eras.go).
	limits, err := extractPParamsLimits(pparams)
	if err != nil {
		return fmt.Errorf("resolve era for opcert counter rule: %w", err)
	}
	return validateOpCertSequence(
		stored,
		found,
		opCert.IssueNumber,
		!limits.era.isTPraos(),
	)
}

// upstreamSyncSkipsForge reports whether the upstream-sync gate declines
// currentSlot. Two states reach it and they carry different evidence.
//
// A known target is direct evidence. The peer has told us, through a header we
// authenticated and admitted, where its chain ends, so we are behind exactly
// when that target leads our tip by more than the tolerance.
//
// A target of zero is not evidence of anything. LedgerState publishes it for
// the whole window between an active-connection switch and the newly selected
// peer's first admitted trusted header (publishActiveUpstream stores the new
// connection key with targetSlot zero; only publishAdmittedUpstreamTarget
// lifts it), so it means "we have not heard from this peer yet", not "this
// peer is ahead of us".
//
// Declining unconditionally on it is what wedged an all-producer network: no
// node forges because each is inside that window, so no new header is produced
// anywhere, so none is admitted, so nothing lifts the target off zero, so no
// node forges. Forging is the only source of new headers there, so the state
// that suppressed forging prevented its own exit, and every node reported
// healthy and connected throughout.
//
// The reference node has no wall-clock lag gate at all. Its forge step builds
// on the selected chain tip whatever the lag and refuses only when the ledger
// view for the slot cannot be forecast from that tip (TraceNoLedgerView in
// NodeKernel/Forge.hs), which happens once the slot is a full stability
// window past the tip (maxFor in Shelley/Ledger/SupportsProtocol.hs). That
// same bound is the only thing applied to an unpublished target:
// forgeSyncToleranceSlots is a bulk-sync heuristic for a KNOWN target and must
// not be reused as a lag bound here: after a restart or an ordinary network
// gap every producer's tip can be further behind the clock than the
// tolerance, and then no node forges the header that would end the window.
//
// window is the stability window in slots, 0 when unknown, in which case the
// forecast bound cannot be evaluated and the node forges.
//
// tipSlot is the LEDGER-APPLIED tip, not the primary chain tip, on both
// branches. That is the conservative reading of "our view": it is the state
// this node would validate and choose transactions against, and it is the
// lower of the two, so a node whose pipeline is behind is measured as behind
// rather than credited with headers it has admitted but not applied.
func (f *BlockForger) upstreamSyncSkipsForge(
	currentSlot, tipSlot, upstreamTip, window uint64,
) bool {
	if upstreamTip == 0 {
		return window > 0 && currentSlot > tipSlot &&
			currentSlot-tipSlot > window
	}
	return upstreamTip > tipSlot &&
		upstreamTip-tipSlot > f.forgeSyncToleranceSlots
}

// logGateSkip logs a slot dropped by a gate that runs before leader
// selection. Such skips are routine and stay at Debug, but one that
// swallows a slot this node was scheduled to lead is a lost block, and
// nothing downstream will ever mention that slot again, so it is raised
// to Warn.
func (f *BlockForger) logGateSkip(
	slot uint64,
	msg string,
	attrs ...any,
) {
	f.logGateSkipScheduled(f.isScheduledLeaderSlot(slot), msg, attrs...)
}

// logGateSkipScheduled is logGateSkip for a caller that has already read
// isScheduledLeaderSlot for the slot -- because it also counts the skip -- so
// the schedule lookup, and the panic recovery around the pluggable checker
// inside it, run once per skip rather than twice.
func (f *BlockForger) logGateSkipScheduled(
	scheduled bool,
	msg string,
	attrs ...any,
) {
	if scheduled {
		f.logger.Warn(msg, append(attrs, "leader_slot", true)...)
		return
	}
	f.logger.Debug(msg, attrs...)
}

// remoteSignerPrepareLead is the minimum time ahead of a scheduled leader
// slot that the forger asks a remote KES signer to open its session. The
// check runs once per slot, so the lead is this rounded up to whole slots,
// and is one whole slot when slots are 3s or longer. With 1s slots it is
// well inside the bursa agent's 10s idle bound on an admitted session, so
// the session prepared here is still open when the slot's header is signed;
// with slots longer than the client's session freshness the sign redials.
const remoteSignerPrepareLead = 3 * time.Second

// prepareRemoteSignerForUpcomingLeaderSlot opens the remote KES signer's
// session in the background when this pool leads a slot within
// remoteSignerPrepareLead of currentSlot, once per leader slot. Failing here
// changes nothing about forging -- Sign reconnects on its own -- but logs an
// unreachable agent seconds before the slot instead of at it.
func (f *BlockForger) prepareRemoteSignerForUpcomingLeaderSlot(
	currentSlot uint64,
) {
	if f.creds == nil || f.leaderChecker == nil {
		return
	}
	leadSlots := uint64(1)
	if f.slotDuration > 0 && f.slotDuration < remoteSignerPrepareLead {
		// Both durations are positive, so the quotient is too.
		leadSlots = uint64( //nolint:gosec
			(remoteSignerPrepareLead + f.slotDuration - 1) / f.slotDuration,
		)
	}
	next, ok := f.nextLeaderSlotSafe(currentSlot + 1)
	if !ok || next > currentSlot+leadSlots ||
		next == f.remoteSignerPreparedSlot {
		return
	}
	f.remoteSignerPreparedSlot = next
	creds, logger, metrics := f.creds, f.logger, f.metrics
	go func() {
		defer func() {
			if r := recover(); r != nil {
				f.reportForgeCallbackPanic("prepare_remote_signer", r)
			}
		}()
		prepared, err := creds.PrepareRemoteSigner()
		if err != nil {
			if metrics != nil {
				metrics.remoteKESSignerNotReady.Inc()
			}
			logger.Warn(
				"remote KES signer not ready ahead of leader slot",
				"leader_slot", next,
				"current_slot", currentSlot,
				"error", err,
			)
			return
		}
		if prepared {
			logger.Debug(
				"remote KES signer session ready for leader slot",
				"leader_slot", next,
			)
		}
	}()
}

// observeSlotSafe reports slot to a leader checker that observes slots,
// recovering a panic for the same reason checkLeaderSafe does: the report is
// accounting, and a fault in it must not stop the producer loop.
func (f *BlockForger) observeSlotSafe(slot uint64) {
	observer, ok := f.leaderChecker.(SlotObserver)
	if !ok {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			f.reportForgeCallbackPanic("slot_observer", r)
		}
	}()
	observer.ObserveSlot(slot)
}

// nextLeaderSlotSafe calls the pluggable leader checker, recovering a panic
// for the same reason isScheduledLeaderSlot does.
func (f *BlockForger) nextLeaderSlotSafe(fromSlot uint64) (
	next uint64,
	ok bool,
) {
	defer func() {
		if r := recover(); r != nil {
			next, ok = 0, false
			f.reportForgeCallbackPanic("schedule", r)
		}
	}()
	return f.leaderChecker.NextLeaderSlot(fromSlot)
}

// isScheduledLeaderSlot reports whether slot is one this node is
// scheduled to lead, by consulting the precomputed VRF leader schedule
// rather than running leader selection. Election.NextLeaderSlot is a
// read-locked scan of the cached schedule for the slot's epoch, so it
// is cheap enough to call on a skip path.
//
// It only decides a log level, so it fails quiet: a checker with no
// cached schedule for that epoch reports false and the skip stays at
// Debug. A panic in the pluggable checker is recovered for the same
// reason checkLeaderSafe recovers one — it must not take down the
// producer-loop goroutine.
func (f *BlockForger) isScheduledLeaderSlot(slot uint64) (scheduled bool) {
	defer func() {
		if r := recover(); r != nil {
			scheduled = false
			f.reportForgeCallbackPanic("schedule", r)
		}
	}()
	if f.leaderChecker == nil {
		return false
	}
	next, ok := f.leaderChecker.NextLeaderSlot(slot)
	return ok && next == slot
}

// verifiedEbSlotSafe calls the optional LeiosVerifiedEbSlot callback,
// recovering any panic so an embedder-supplied implementation cannot terminate
// the forger's producer-loop goroutine -- the same contract every other
// pluggable forging callback has.
//
// A recovered panic reports slot 0, which is "no corroborated endorser block":
// the state a node without the signal is in anyway. The signal is optional
// evidence, so a fault inside it must not refuse a leader slot; the remaining
// evidence (the primary chain tip and the applied tip) still gates the forge.
// An unset callback reports 0 for the same reason.
func (f *BlockForger) verifiedEbSlotSafe() (slot uint64) {
	defer func() {
		if r := recover(); r != nil {
			slot = 0
			f.reportForgeCallbackPanic("endorser_block_slot", r)
		}
	}()
	if f.leiosVerifiedEbSlot == nil {
		return 0
	}
	return f.leiosVerifiedEbSlot()
}

// checkLeaderSafe calls the pluggable LeaderChecker, recovering any
// panic so a misbehaving implementation cannot terminate the forger's
// producer-loop goroutine. A recovered panic is treated as "not
// leader" for this slot, the same conservative outcome as a checker
// that simply returns false.
func (f *BlockForger) checkLeaderSafe(slot uint64) (isLeader bool) {
	return f.checkLeaderSafeForAttempt(slot, nil)
}

func (f *BlockForger) checkLeaderObserved(
	ctx context.Context,
	slot uint64,
) bool {
	a := forgeAttemptFrom(ctx)
	if a == nil {
		return f.checkLeaderSafe(slot)
	}
	end := beginForgePhase(ctx, "block.forge.leader_check")
	a.leaderChecked = true
	a.leader = f.checkLeaderSafeForAttempt(slot, a)
	end(
		attribute.Bool("forge.leader", a.leader),
		attribute.Bool("forge.checker_panic", a.checkerPanic),
	)
	return a.leader
}

func (f *BlockForger) checkLeaderSafeForAttempt(
	slot uint64,
	attempt *forgeAttempt,
) (isLeader bool) {
	defer func() {
		if r := recover(); r != nil {
			isLeader = false
			if attempt != nil {
				attempt.checkerPanic = true
			}
			f.reportForgeCallbackPanic("selection", r)
		}
	}()
	return f.leaderChecker.ShouldProduceBlock(slot)
}

// SlotArbiter chooses which of a node's pools forges a slot that several of
// them lead.
//
// The winner is chosen from leader VRF alone, before the winner's own later
// refusals (operational certificate counter, stale tip, a credential change)
// and before it builds, validates and adopts. A pool that yields therefore
// waits for the winner's outcome rather than giving the slot up: it skips the
// slot only once a pool of the node has adopted a block for it, and forges
// when the winner reports that it adopted none, when ctx ends, or when the
// slot's retry deadline passes without a report. Any doubt forges: an extra
// block of the node's own costs less than a lost slot.
type SlotArbiter interface {
	// YieldSlot reports whether the pool asking should leave slot to another
	// pool of the same node, because that pool leads it too and wins the
	// tiebreak, and which pool that is.
	YieldSlot(slot uint64) (yield bool, winner string)
	// AwaitWinner waits, after YieldSlot said to yield, until the slot's
	// outcome is known or until passes. It returns true only when a pool of
	// the node adopted a block for slot; false means forge.
	AwaitWinner(ctx context.Context, slot uint64, until time.Time) (adopted bool)
	// ReportSlot records the outcome of the asking pool's forge check for
	// slot: adopted when it adopted its own block. Every forge check reports
	// once, on every exit, so a winner that refuses or fails releases the
	// slot to a pool waiting on it.
	ReportSlot(slot uint64, adopted bool)
}

// yieldSlotSafe calls the pluggable SlotArbiter, recovering a panic. A
// recovered panic forges: the arbiter only prevents a second block of this
// node's own, so failing open costs at most one extra block in a slot both
// pools lead, while failing closed would lose the slot.
func (f *BlockForger) yieldSlotSafe(slot uint64) (yield bool, winner string) {
	if f.slotArbiter == nil {
		return false, ""
	}
	defer func() {
		if r := recover(); r != nil {
			yield, winner = false, ""
			f.reportForgeCallbackPanic("slot_arbiter", r)
		}
	}()
	return f.slotArbiter.YieldSlot(slot)
}

// yieldWaitDeadline bounds how long a pool that yielded slot waits for the
// winner's outcome: the slot's retry deadline, so the pool still has the rest
// of the slot to forge if the winner adopts nothing, and the forge loop wakes
// for the next slot on time. A slot shorter than the retry margin has that
// deadline behind it already, and would not wait at all, so both pools would
// forge; it waits half of what remains of the slot instead. Without a slot
// clock answer it waits one slot.
func (f *BlockForger) yieldWaitDeadline(slot uint64) time.Time {
	if end, ok := f.slotEnd(slot); ok {
		deadline := end.Add(-f.forgeSelectionRetryMargin)
		if now := f.now(); !deadline.After(now) {
			deadline = now.Add(end.Sub(now) / 2)
		}
		return deadline
	}
	wait := f.slotDuration
	if wait <= 0 {
		wait = time.Second
	}
	return f.now().Add(wait)
}

// awaitWinnerSafe calls SlotArbiter.AwaitWinner, recovering a panic. A
// recovered panic forges, for the reason yieldSlotSafe gives.
func (f *BlockForger) awaitWinnerSafe(
	ctx context.Context,
	slot uint64,
	until time.Time,
) (adopted bool) {
	defer func() {
		if r := recover(); r != nil {
			adopted = false
			f.reportForgeCallbackPanic("slot_arbiter", r)
		}
	}()
	return f.slotArbiter.AwaitWinner(ctx, slot, until)
}

// reportSlotSafe calls SlotArbiter.ReportSlot, recovering a panic. A pool
// waiting on a report that never comes forges at its deadline.
func (f *BlockForger) reportSlotSafe(slot uint64, adopted bool) {
	if f.slotArbiter == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			f.reportForgeCallbackPanic("slot_arbiter", r)
		}
	}()
	f.slotArbiter.ReportSlot(slot, adopted)
}

// validateForgedBlockSafe calls the pluggable BlockValidator,
// recovering any panic so a misbehaving implementation cannot
// terminate the forger's producer-loop goroutine. A recovered panic
// is treated as a validation failure so the block is dropped rather
// than adopted with unknown validity.
func (f *BlockForger) validateForgedBlockSafe(ctx context.Context,
	block ledger.Block,
	blockCbor []byte,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("block validator panic: %v", r)
			f.reportForgeCallbackPanic("validation", r)
		}
	}()
	return f.blockValidator.ValidateForgedBlock(ctx, block, blockCbor)
}

// unappliedAlternativeContext binds the sibling's parent to the applied
// snapshot and its rival to the selected block in the same tip reading.
func (f *BlockForger) unappliedAlternativeContext(
	ctx context.Context,
	gates forgeTipGates,
) (BlockContext, bool) {
	if !gates.appliedTipAncestor || gates.unappliedBlocks != 1 {
		return BlockContext{}, false
	}
	alternative, ok := f.alternativeBlockContext(ctx, gates.currentSlot)
	if !ok || !pointsEqual(alternative.Parent, gates.appliedTip) ||
		!pointsEqual(alternative.Rival.Point, gates.primaryTip) ||
		alternative.BlockNumber != gates.primaryTipBlockNumber {
		return BlockContext{}, false
	}
	return alternative, true
}

// alternativeBlockContext resolves the context for forging an alternative to
// the block already at the tip: the tip's block number, and the tip's
// predecessor as parent. This is what ouroboros-consensus'
// mkCurrentBlockContext returns for EQ.
//
// It reports false -- and the caller declines the contested slot -- whenever
// any part of the capability is missing: no durable forge fence, an unwired
// chain context or sibling adopter, a BlockBuilder that cannot take an
// explicit context, a tip with no resolvable predecessor, a tip that is no
// longer at the contested slot, or a predecessor that does not sit strictly
// below it. Declining costs one block; guessing a parent here costs a
// signature over a block no peer will accept.
func (f *BlockForger) alternativeBlockContext(
	ctx context.Context,
	slot uint64,
) (BlockContext, bool) {
	// A durable fence is a precondition for contesting a slot at all,
	// because this path cannot tell a rival's block from our own.
	//
	// The caller's "slot already has our own block" gate reads fenceLoaded,
	// and lastForgedSlot is in-memory only when no store is wired. Restart a
	// producer inside a slot it has already forged for and that gate cannot
	// fire: the tip is our own block, the slot equals the tip's, and this
	// function would hand back a context naming our own block as the rival.
	// Forging that alternative signs a second, different block for a slot
	// whose first block may already have reached peers -- equivocation, and
	// the adoption would roll our own good block off the tip to do it.
	//
	// A wired store makes the situation unreachable: the fence is loaded at
	// construction, so the gate refuses the slot before this is called and
	// reserveForgeSlot would refuse it again. Conceding a genuinely
	// contested slot is one block; equivocating is a slashable-class
	// protocol violation, so decline rather than guess.
	if f.fenceStore == nil {
		return BlockContext{}, false
	}
	if f.chainContext == nil || f.siblingAdopter == nil {
		return BlockContext{}, false
	}
	if _, ok := f.blockBuilder.(AlternativeBlockBuilder); !ok {
		return BlockContext{}, false
	}
	parent, tip, ok := f.chainContext.TipPredecessor(ctx)
	if !ok {
		return BlockContext{}, false
	}
	// Read from the chain rather than trusting the slot-clock snapshot the
	// gate above used: the tip must still be a block at the contested slot,
	// and its parent must sit strictly below that slot.
	if tip.Point.Slot != slot || parent.Slot >= slot {
		return BlockContext{}, false
	}
	return BlockContext{
		Parent:      parent,
		BlockNumber: tip.BlockNumber,
		Rival:       tip,
	}, true
}

// adoptedIdenticalBlock reports whether this node's own block for the slot
// reached the chain by another route after it was refused here: with a shared
// KES signer, another producer of the pool builds the byte-identical block
// (same hash), the signer signs that header for both, and the chain holds or
// has queued the other producer's copy. The block counts as held when it is on
// the primary chain or is the crypto-verified header frontier waiting for its
// body. That is the pool's block for the slot, not a missed slot; a different
// block at the slot does not qualify.
func (f *BlockForger) adoptedIdenticalBlock(
	block ledger.Block,
	refusal error,
) bool {
	if !f.sharedKESSigner || block == nil {
		return false
	}
	point := ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
	held := pointsEqual(f.slotClock.PrimaryChainTip(), point)
	if !held {
		if safety, ok := f.slotClock.(ForgeSafetyTipProvider); ok {
			_, headerTip, _, onChain, err := safety.PrimaryChainTipRelationAndHeader(
				point,
			)
			held = err == nil &&
				(onChain || pointsEqual(headerTip.Point, point))
		}
	}
	if !held {
		return false
	}
	f.logger.Info(
		"forge skip: identical block for this slot is already on the chain",
		"slot", block.SlotNumber(),
		"hash", hex.EncodeToString(point.Hash),
		"refusal", refusal,
	)
	return true
}

// adoptSiblingBlockSafe offers a forged alternative to chain selection,
// recovering any panic from the pluggable adopter for the same reason
// addBlockSafe does. A recovered panic is treated as an adoption failure.
func (f *BlockForger) adoptSiblingBlockSafe(ctx context.Context,
	block ledger.Block,
	_ []byte,
) (adopted bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			adopted = false
			err = fmt.Errorf("sibling block adopter panic: %v", r)
			f.reportForgeCallbackPanic("publication", r)
		}
	}()
	return f.siblingAdopter.AdoptLocalForgedSibling(ctx, block)
}

// addBlockSafe calls the pluggable BlockBroadcaster, recovering any
// panic so a misbehaving implementation cannot terminate the forger's
// producer-loop goroutine. A recovered panic is treated as a publish
// failure, matching the existing error path for a broadcaster that
// returns an error.
func (f *BlockForger) addBlockSafe(ctx context.Context,
	block ledger.Block,
	blockCbor []byte,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("block broadcaster panic: %v", r)
			f.reportForgeCallbackPanic("publication", r)
		}
	}()
	return f.blockBroadcaster.AddBlock(ctx, block, blockCbor)
}

// txPanicReportingBuilder is a BlockBuilder that recovers panics from
// transaction re-validation and lets the forger report them.
type txPanicReportingBuilder interface {
	// setTxValidationPanicReporter replaces the builder's reporter. It is
	// called once, during forger construction.
	setTxValidationPanicReporter(report func(recovered any))
}

// reportTxValidationPanic logs and counts a panic from re-validating one
// transaction.
func (f *BlockForger) reportTxValidationPanic(recovered any) {
	f.reportForgeCallbackPanic(forgePanicPhaseTxValidation, recovered)
}

// reportForgeCallbackPanic logs and records metrics for a panic
// recovered from a pluggable forging callback. Safe to call when
// metrics are nil.
func (f *BlockForger) reportForgeCallbackPanic(phase string, r any) {
	if f.metrics != nil {
		f.metrics.forgePanicRecovered.WithLabelValues(phase).Inc()
	}
	f.logger.Error(
		"forge callback panic recovered",
		"phase", phase,
		"panic", r,
		"stack", string(debug.Stack()),
	)
}

// CredentialsUsable reports why the loaded credentials could not sign at the
// current slot, or nil when they could: loaded, carrying a validated KES
// lifetime, and inside the operational certificate's KES window.
func (f *BlockForger) CredentialsUsable() error {
	slot, err := f.slotClock.CurrentSlot()
	if err != nil {
		return fmt.Errorf("current slot: %w", err)
	}
	period, err := CurrentKESPeriod(slot, f.slotClock.SlotsPerKESPeriod())
	if err != nil {
		return err
	}
	return f.creds.usableAtKESPeriod(period)
}

// registerCredentialMetrics exports the operational-certificate state an
// operator reads to schedule rotation and failover. They are evaluated when
// scraped rather than on every slot, and nothing is cached: a credential
// reload or a newly applied block shows on the next scrape.
func (f *BlockForger) registerCredentialMetrics(
	reg prometheus.Registerer,
	ledgerView LedgerView,
) {
	factory := promauto.With(reg)
	factory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "dingo_forge_opcert_counter_loaded",
			Help: "issue number of the operational certificate currently loaded; the next certificate to issue carries the on-chain counter plus one",
		},
		func() float64 {
			if opCert := f.creds.GetOpCert(); opCert != nil {
				return float64(opCert.IssueNumber)
			}
			return math.NaN()
		},
	)
	factory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "dingo_forge_opcert_counter_onchain",
			Help: "highest operational certificate issue number the ledger has applied for this pool, as persisted by block application; NaN while none has been observed",
		},
		func() float64 {
			if ledgerView == nil {
				return math.NaN()
			}
			poolID := f.creds.GetPoolID()
			counter, found, err := ledgerView.LatestOpCertSequence(poolID)
			if err != nil || !found {
				return math.NaN()
			}
			return float64(counter)
		},
	)
	factory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "dingo_forge_slots_per_kes_period",
			Help: "slots in one KES period, from the Shelley genesis",
		},
		func() float64 { return float64(f.slotClock.SlotsPerKESPeriod()) },
	)
	factory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "dingo_forge_credentials_valid",
			Help: "1 when the loaded credentials could sign at the current slot (loaded, validated, inside the operational certificate's KES window), 0 otherwise",
		},
		func() float64 {
			if f.CredentialsUsable() != nil {
				return 0
			}
			return 1
		},
	)
}

// updateKESMetrics updates KES protocol-lifetime gauges for the current slot.
// Safe to call when metrics are nil.
func (f *BlockForger) updateKESMetrics(
	currentPeriod uint64,
	generation *credentialGeneration,
) {
	if f.metrics == nil {
		return
	}
	f.metrics.currentKESPeriod.Set(float64(currentPeriod))
	f.metrics.remainingKESPeriods.Set(
		float64(generation.periodsRemaining(currentPeriod)),
	)
	f.updateKESPolicyMetrics(generation)
}

func (f *BlockForger) updateKESPolicyMetrics(
	generation *credentialGeneration,
) {
	if f.metrics == nil {
		return
	}
	f.metrics.opCertStartKES.Set(float64(generation.opCertStartKES))
	f.metrics.opCertExpiryKES.Set(float64(generation.opCertExpiryKES))
}

// SlotBattleOutcome returns a function that records the settled outcome of a
// slot battle fought by the block this forger forged at slot with hash, or nil
// when it did not forge that block. The ledger asks when it detects the battle,
// while the slot tracker still holds the block, and calls the function when the
// battle settles a security parameter of blocks later, by which time the
// tracker may have evicted the block.
func (f *BlockForger) SlotBattleOutcome(
	slot uint64,
	hash []byte,
) func(won bool) {
	forged, ok := f.slotTracker.WasForgedByUs(slot)
	if !ok || !bytes.Equal(forged, hash) {
		return nil
	}
	return func(won bool) {
		if f.metrics == nil {
			return
		}
		result := slotBattleLost
		if won {
			result = slotBattleWon
		}
		f.metrics.slotBattleOutcome.WithLabelValues(result).Inc()
	}
}

// RecordSlotBattle increments the slot battles counter. This is
// called from external components (e.g., LedgerState) when a slot
// battle is detected.
func (f *BlockForger) RecordSlotBattle() {
	if f.metrics != nil {
		f.metrics.slotBattlesTotal.Inc()
	}
}

// VRFProofForSlot generates a VRF proof for leader election at the given slot.
// Returns (proof, output, error).
func (f *BlockForger) VRFProofForSlot(
	slot uint64,
	epochNonce []byte,
) ([]byte, []byte, error) {
	if f.mode == ModeDev {
		// Dev mode: return dummy proof
		return make([]byte, vrf.ProofSize), make([]byte, vrf.OutputSize), nil
	}

	if f.creds == nil || !f.creds.IsLoaded() {
		return nil, nil, errors.New("credentials not loaded")
	}

	// Validate slot fits in int64 before conversion
	if slot > math.MaxInt64 {
		return nil, nil, fmt.Errorf("slot %d exceeds int64 max", slot)
	}

	// Create VRF input from the slot and epoch nonce.
	alpha, err := eras.VRFInputPraos(slot, epochNonce)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create VRF input: %w", err)
	}

	return f.creds.VRFProve(alpha)
}

// SignBlockHeader signs a block header with KES.
func (f *BlockForger) SignBlockHeader(
	kesPeriod uint64,
	headerBytes []byte,
) ([]byte, error) {
	if f.mode == ModeDev {
		// Dev mode: return dummy signature
		return make([]byte, 448), nil // KES signature size for depth 6
	}

	if f.creds == nil || !f.creds.IsLoaded() {
		return nil, errors.New("credentials not loaded")
	}

	generation := f.creds.acquireCredentialGeneration()
	defer generation.release()
	if err := generation.validateKESPeriod(kesPeriod); err != nil {
		return nil, fmt.Errorf(
			"cannot sign block header outside operational certificate lifetime: %w",
			err,
		)
	}
	if err := generation.updateKESPeriod(kesPeriod); err != nil {
		return nil, fmt.Errorf("failed to update KES period: %w", err)
	}
	return generation.kesSign(kesPeriod, headerBytes)
}

// SlotTracker returns the forger's slot tracker, which can be used
// by other components (e.g., chainsync) to detect slot battles.
func (f *BlockForger) SlotTracker() *SlotTracker {
	return f.slotTracker
}

// slotClockPosition places a slot-clock reading relative to the slot
// being forged.
type slotClockPosition int

const (
	// slotClockInSlot: the clock is still inside the slot being forged,
	// so its next-boundary answer describes that slot's own end.
	slotClockInSlot slotClockPosition = iota
	// slotClockPastSlot: the clock has already left the slot, so the
	// slot ended at or before now.
	slotClockPastSlot
	// slotClockBeforeSlot: the forge is ahead of the clock, so the
	// next-boundary answer belongs to an earlier slot and says nothing
	// about this one.
	slotClockBeforeSlot
)

func positionOfSlotClock(observed, slot uint64) slotClockPosition {
	switch {
	case observed > slot:
		return slotClockPastSlot
	case observed < slot:
		return slotClockBeforeSlot
	default:
		return slotClockInSlot
	}
}

// slotEndTime returns the instant the slot being forged ends. ok is false
// when the slot clock cannot answer for this slot, which leaves the caller
// to pick its own bound rather than guessing at one.
//
// NextSlotTime is derived from the clock's own current slot, so a reading
// taken on either side of it can belong to a different slot than the one
// being forged. The clock slot is therefore read before and after: only a
// reading that brackets NextSlotTime inside the forged slot proves the
// boundary belongs to it. A clock that has moved past the slot reports an
// end of now -- the tightest bound that can be proven, and enough for
// every caller, all of which only ask whether the slot is over.
func (f *BlockForger) slotEndTime(slot uint64) (time.Time, bool) {
	if f.slotClock == nil {
		return time.Time{}, false
	}
	before, err := f.slotClock.CurrentSlot()
	if err != nil {
		return time.Time{}, false
	}
	switch positionOfSlotClock(before, slot) {
	case slotClockPastSlot:
		return f.now(), true
	case slotClockBeforeSlot:
		return time.Time{}, false
	case slotClockInSlot:
		// The boundary read below can still be trusted; fall through.
	}
	slotEnd, err := f.slotClock.NextSlotTime()
	if err != nil || slotEnd.IsZero() {
		return time.Time{}, false
	}
	after, err := f.slotClock.CurrentSlot()
	if err != nil {
		return time.Time{}, false
	}
	switch positionOfSlotClock(after, slot) {
	case slotClockPastSlot:
		// The clock crossed the boundary while it was being read, so
		// slotEnd is the *next* slot's end -- a budget this forge does
		// not have.
		return f.now(), true
	case slotClockBeforeSlot:
		return time.Time{}, false
	case slotClockInSlot:
		// Both readings bracket NextSlotTime inside the forged slot,
		// so the boundary belongs to it.
	}
	return slotEnd, true
}

// ebSelectionBudget returns the instant endorser-block selection must stop
// at for the given slot, and whether the slot's window has already closed.
//
// expired is true when the slot is over. No endorser block is produced
// then: its hash is committed into the ranking-block header, so selecting
// after the slot has closed only delays the block that actually extends
// the chain, and it buys nothing -- the endorser block is announced by
// that same ranking block, so if the ranking block is orphaned for being
// late the endorser block cannot be certified through it either.
//
// When the slot clock cannot place this forge in its slot, the deadline is
// the fixed foreground budget instead. Unbounded is never an option: every
// candidate costs a full ledger re-validation, so a pass over a deep
// mempool runs for seconds, and it is no more acceptable without a clock
// than with one.
//
// The reserve is what ranking-block assembly, signing, adoption and
// broadcast get after the endorser block is finished, and it is taken from
// the time actually remaining rather than as a fixed slice: on a network
// whose slots are shorter than the configured reserve a fixed subtraction
// would put the deadline before the slot began, leaving selection no
// budget at all.
func (f *BlockForger) ebSelectionBudget(slot uint64) (time.Time, bool) {
	slotEnd, ok := f.slotEndTime(slot)
	now := f.now()
	budgetDeadline := now.Add(defaultForgeEBSelectionBudget)
	if !ok {
		return budgetDeadline, false
	}
	remaining := slotEnd.Sub(now)
	if remaining <= 0 {
		return time.Time{}, true
	}
	reserve := f.forgeEBSelectionReserve
	if half := remaining / 2; reserve > half {
		reserve = half
	}
	reserveDeadline := slotEnd.Add(-reserve)
	if budgetDeadline.Before(reserveDeadline) {
		return budgetDeadline, false
	}
	return reserveDeadline, false
}

// checkAndForgeLeiosEB attempts to produce and broadcast a Leios endorser
// block for the given slot. It is called by the slot leader before RB
// construction so the EB can begin diffusing while the RB is assembled.
func (f *BlockForger) checkAndForgeLeiosEB(
	ctx context.Context,
	slot uint64,
	basis leiosSelectionBasis,
) (*LeiosEndorserBlockAnnouncement, error) {
	endEndorser := beginForgePhase(ctx, "block.forge.leios.endorser")
	defer endEndorser()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	allowed, reason, err := f.leiosChecker.MayProduceEndorserBlock(slot)
	if err != nil {
		return nil, fmt.Errorf("leios produce check: %w", err)
	}
	if !allowed {
		f.logger.Debug(
			"leios EB skipped",
			"slot", slot,
			"reason", reason,
		)
		if f.metrics != nil {
			f.metrics.leiosEbSkipped.WithLabelValues(reason).Inc()
		}
		return nil, nil
	}

	// Bound selection by the slot before touching the mempool. Every
	// candidate costs a full ledger re-validation, so an unbounded pass
	// over a deep mempool runs for seconds -- and because the endorser
	// block's hash is committed into the ranking-block header, all of
	// that time is spent before the block that actually extends the
	// chain can be signed.
	selectionDeadline, slotExpired := f.ebSelectionBudget(slot)
	if slotExpired {
		f.logger.Debug(
			"leios EB skipped: slot window already closed",
			"slot", slot,
		)
		if f.metrics != nil {
			f.metrics.leiosEbSkipped.WithLabelValues("slot_expired").Inc()
		}
		return nil, nil
	}

	// Resolve capacity before mempool work. Unknown slot parameters must not
	// fall back to operator caps that may exceed the protocol's limits.
	caps, capacityKnown := f.leiosEBCapsForSlot(slot)
	if !capacityKnown {
		f.logger.Debug("leios EB skipped", "slot", slot,
			"reason", "protocol_capacity_unavailable")
		if f.metrics != nil {
			f.metrics.leiosEbSkipped.WithLabelValues("protocol_capacity_unavailable").
				Inc()
		}
		return nil, nil
	}

	if f.leiosPrebuild != nil && basis.closure == nil && basis.receipt != nil {
		endConsume := beginForgePhase(ctx, "block.forge.leios.prebuild_consume")
		cached, reason := f.leiosPrebuild.take(
			ctx,
			slot,
			basis.parentHash,
			caps,
		)
		if cached != nil {
			announcement, err := f.broadcastPreparedLeiosEndorserBlock(
				ctx,
				cached,
			)
			if !errors.Is(err, errLeiosPrebuildStale) {
				if tracing.Enabled() {
					endConsume(
						attribute.Bool("forge.prebuilt", true),
						attribute.String("forge.prebuild_result", reason),
						attribute.Int("forge.candidates", cached.candidates),
						attribute.Int("forge.selected", len(cached.bodies)),
					)
				}
				if f.metrics != nil {
					f.metrics.leiosPrebuildTotal.WithLabelValues(reason).Inc()
				}
				*basis.receipt = cached.receipt
				if err == nil && basis.rankingTransactions != nil {
					*basis.rankingTransactions = cloneMempoolTransactions(
						cached.rankingTransactions,
					)
				}
				if err == nil && basis.rankingBlockBodies != nil {
					*basis.rankingBlockBodies = cloneTransactionBodies(
						cached.rankingBodies,
					)
				}
				return announcement, err
			}
			reason = "stale"
		}
		if tracing.Enabled() {
			endConsume(
				attribute.Bool("forge.prebuilt", false),
				attribute.String("forge.prebuild_result", reason),
			)
		}
		if f.metrics != nil {
			f.metrics.leiosPrebuildTotal.WithLabelValues(reason).Inc()
		}
	}
	prepared, err := f.prepareLeiosEndorserBlock(
		ctx,
		slot,
		basis,
		caps,
		selectionDeadline,
	)
	if err != nil || prepared == nil {
		return nil, err
	}
	announcement, err := f.broadcastPreparedLeiosEndorserBlock(ctx, prepared)
	if err == nil && announcement != nil && basis.rankingTransactions != nil {
		*basis.rankingTransactions = cloneMempoolTransactions(
			prepared.rankingTransactions,
		)
	}
	if err == nil && announcement != nil && basis.rankingBlockBodies != nil {
		*basis.rankingBlockBodies = cloneTransactionBodies(
			prepared.rankingBodies,
		)
	}
	return announcement, err
}

func (f *BlockForger) prepareLeiosEndorserBlock(
	ctx context.Context,
	slot uint64,
	basis leiosSelectionBasis,
	caps leiosEBCaps,
	selectionDeadline time.Time,
) (*preparedLeiosEndorserBlock, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var err error
	endSnapshot := beginForgePhase(ctx, "block.forge.leios.mempool_snapshot")
	allTxs := f.leiosMempool.Transactions()
	txs := allTxs
	if basis.closure != nil && len(basis.closure.txIDs) > 0 {
		txs = make([]MempoolTransaction, 0, len(allTxs))
		for _, tx := range allTxs {
			if basis.closure.applies(tx.Hash) {
				continue
			}
			txs = append(txs, tx)
		}
	}
	endSnapshot()
	if len(txs) == 0 {
		f.logger.Debug("leios EB skipped: mempool empty", "slot", slot)
		if f.metrics != nil && !basis.speculative {
			f.metrics.leiosEbSkipped.WithLabelValues("no_transactions").Inc()
		}
		return nil, nil
	}
	limits := leiosSelectionLimits{
		now:      f.now,
		deadline: selectionDeadline,
		caps:     caps,
	}
	if f.eraParams != nil && !isNilProtocolParamsProvider(f.eraParams) {
		rankingLimits, limitsErr := extractPParamsLimits(
			f.eraParams.ProtocolParamsForSlot(slot),
		)
		if limitsErr != nil {
			return nil, fmt.Errorf(
				"resolve ranking-block transaction capacity: %w",
				limitsErr,
			)
		}
		// If the ranking block certifies a closure, then it gets no ranking
		// limits, so that no prefix is selected for it: a certifying block
		// carries no transactions (CIP-0164), and a prefix would make the
		// builder drop the announcement of the endorser block built after it.
		if rankingLimits.era == eraDijkstra && basis.closure == nil {
			limits.ranking = &rankingLimits
		}
	}
	candidateCount := len(txs)
	endSelection := beginForgePhase(ctx, "block.forge.leios.select")
	selectStart := f.now()
	var validatedTxs []MempoolTransaction
	var rankingTransactions []MempoolTransaction
	var preparedBodies [][]byte
	var rankingBodies [][]byte
	basis.preparedBodies = &preparedBodies
	basis.rankingBodies = &rankingBodies
	basis.onTxValidationPanic = f.reportTxValidationPanic
	var truncated bool
	if provider, ok := f.leiosValidator.(PreparedLeiosSelectionProvider); ok &&
		basis.receipt != nil &&
		len(basis.parentHash) > 0 {
		rankingTransactions,
			validatedTxs,
			truncated,
			*basis.receipt,
			err = selectPreparedLeiosTransactions(
			ctx,
			txs,
			provider,
			limits,
			basis,
		)
	} else {
		validatedTxs, truncated, err = selectValidLeiosTransactions(
			ctx, txs, f.leiosValidator, limits, basis,
		)
	}
	selectDuration := f.now().Sub(selectStart)
	endSelection(
		attribute.Int("forge.candidates", candidateCount),
		attribute.Int("forge.selected", len(validatedTxs)),
		attribute.Bool("forge.selection_truncated", truncated),
	)
	if f.metrics != nil && !basis.speculative {
		f.metrics.leiosEbSelectionSeconds.Observe(selectDuration.Seconds())
		if truncated {
			f.metrics.leiosEbSelectionTruncated.Inc()
		}
	}
	if errors.Is(err, ErrTxValidationParentMismatch) {
		// The ledger has not applied the parent this ranking block is built
		// on (the tip gates admit a short apply backlog), so the parent's
		// state, and any certified closure it applied, cannot be validated
		// against. Selecting against the older state could re-pack
		// transactions that state has not yet seen applied.
		f.logger.Debug(
			"leios EB skipped: ledger tip is not the ranking block's parent",
			"slot", slot,
			"error", err,
		)
		if f.metrics != nil && !basis.speculative {
			f.metrics.leiosEbSkipped.WithLabelValues("ledger_not_at_parent").
				Inc()
		}
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("validate leios EB transactions: %w", err)
	}
	if truncated {
		f.logger.Warn(
			"leios endorser block selection reached its deadline",
			"slot", slot,
			"candidates", len(txs),
			"selected", len(validatedTxs),
		)
	}
	txs = validatedTxs
	if len(txs) == 0 {
		f.logger.Debug("leios EB skipped: no valid transactions", "slot", slot)
		if f.metrics != nil && !basis.speculative {
			f.metrics.leiosEbSkipped.WithLabelValues("no_valid_transactions").
				Inc()
		}
		return nil, nil
	}

	endEBBuild := beginForgePhase(ctx, "block.forge.leios.build")
	buildStart := f.now()
	var ebCbor, ebHash []byte
	var bodies [][]byte
	if preparedBodies != nil {
		ebCbor, ebHash, bodies, err = buildPreparedLeiosEB(preparedBodies, caps)
	} else {
		ebCbor, ebHash, bodies, err = buildLeiosEB(txs, caps)
	}
	buildDuration := f.now().Sub(buildStart)
	endEBBuild()
	if err != nil {
		if errors.Is(err, errNoValidTxRefs) {
			f.logger.Debug("leios EB skipped: no valid tx refs", "slot", slot)
			if f.metrics != nil && !basis.speculative {
				f.metrics.leiosEbSkipped.WithLabelValues("no_valid_tx_refs").
					Inc()
			}
			return nil, nil
		}
		return nil, fmt.Errorf("build leios EB: %w", err)
	}

	var receipt LeiosValidationReceipt
	if basis.receipt != nil {
		receipt = *basis.receipt
	}
	return &preparedLeiosEndorserBlock{
		slot: slot, parent: append([]byte(nil), basis.parentHash...), caps: caps,
		raw: ebCbor, hash: ebHash, bodies: bodies, candidates: candidateCount, truncated: truncated,
		selectDuration: selectDuration, buildDuration: buildDuration, receipt: receipt,
		rankingTransactions: cloneMempoolTransactions(rankingTransactions),
		rankingBodies:       cloneTransactionBodies(rankingBodies),
	}, nil
}

func (f *BlockForger) broadcastPreparedLeiosEndorserBlock(
	ctx context.Context,
	prepared *preparedLeiosEndorserBlock,
) (*LeiosEndorserBlockAnnouncement, error) {
	// Pass the transaction bodies alongside the manifest so the endorser
	// block can be served to peers over leios-fetch (they request the bodies
	// after fetching the manifest).
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	endBroadcast := beginForgePhase(ctx, "block.forge.leios.broadcast")
	broadcastStart := f.now()
	if prepared.prebuilt &&
		!prepared.isCurrent(ctx, prepared.parent, prepared.slot) {
		endBroadcast()
		return nil, errLeiosPrebuildStale
	}
	broadcastErr := f.leiosEBCaster.BroadcastEndorserBlock(
		prepared.slot,
		prepared.hash,
		prepared.raw,
		prepared.bodies,
	)
	broadcastDuration := f.now().Sub(broadcastStart)
	endBroadcast()
	if broadcastErr != nil {
		return nil, fmt.Errorf("broadcast leios EB: %w", broadcastErr)
	}

	// Endorser-block construction is what a Leios leader slot is mostly
	// spent on, and its hash has to be final before the ranking-block
	// header can be signed, so this breakdown is where a late block is
	// diagnosed from.
	f.logger.Info(
		"leios endorser block produced",
		"slot", prepared.slot,
		"hash", hex.EncodeToString(prepared.hash),
		"tx_refs", len(prepared.bodies),
		"candidates", prepared.candidates,
		"truncated", prepared.truncated,
		"prebuilt", prepared.prebuilt,
		"eb_select", prepared.selectDuration,
		"eb_build", prepared.buildDuration,
		"eb_broadcast", broadcastDuration,
	)
	if f.metrics != nil {
		f.metrics.leiosEbForged.Inc()
	}
	return &LeiosEndorserBlockAnnouncement{
		Hash: lcommon.NewBlake2b256(prepared.hash),
		Size: uint64(len(prepared.raw)),
	}, nil
}

// selectValidLeiosTransactions re-validates an ordered mempool snapshot with
// the same UTxO overlay semantics used at admission. Parent outputs are exposed
// only after the parent passes, so rejecting a parent also rejects descendants
// that depend on it. LedgerState pins the whole pass to one publication through
// TxValidationSessionProvider, and, given basis.parentHash, to a publication
// whose tip is that parent (ParentPinnedTxValidationSessionProvider).
//
// basis.closure is the certified closure the announcing ranking block applies
// ahead of the endorser block. Its transactions are already applied in the
// state the endorser block extends, so they are never selected, and their
// effects seed the selection overlays (LeiosCertifiedClosureOverlays): a
// candidate conflicting with an input they consume is rejected, one spending
// an output they create is admitted, and candidates see the account state
// they leave.
func selectValidLeiosTransactions(ctx context.Context,
	txs []MempoolTransaction,
	validator TxValidator,
	limits leiosSelectionLimits,
	basis leiosSelectionBasis,
) ([]MempoolTransaction, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if validator == nil {
		return txs, false, nil
	}
	truncated := false
	selected := make([]MempoolTransaction, 0, len(txs))
	capacity := leiosEBCapacity{caps: limits.caps}
	err := withLeiosSelectionSession(ctx,
		validator,
		basis.parentHash,
		basis.closure.transactions(),
		limits.caps.aggregateBounded,
		func(
			validate TxValidationFunc,
			refScriptSize TxRefScriptSizeFunc,
			stillCurrent func() bool,
			overlays LeiosSelectionOverlays,
		) error {
			consumed, created, accounts :=
				overlays.Consumed, overlays.Created, overlays.Accounts
			preparation := newLeiosCandidatePreparation(txs, 0)
			defer preparation.close()
			preparation.expired = limits.expired
			for range txs {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !stillCurrent() {
					// A ledger publication landed mid-pass. Every
					// candidate validated from here would be checked
					// against a superseded generation and the whole
					// selection rejected anyway.
					return errTxValidationSnapshotChanged
				}
				if limits.expired() {
					// Out of slot budget. The prefix selected so far is
					// a valid closure: candidates are considered in
					// mempool order and a parent's outputs are exposed
					// only after the parent passes, so a descendant
					// never survives without its parent. An endorser
					// block with fewer references beats one that
					// arrives after its slot.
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
				if !stillCurrent() {
					return errTxValidationSnapshotChanged
				}
				if limits.expired() {
					truncated = true
					break
				}
				mempoolTx := candidate.mempool
				if candidate.err != nil ||
					basis.closure.applies(mempoolTx.Hash) {
					continue
				}
				tx, blockTx := candidate.tx, candidate.blockTx
				if guardTxValidation(
					mempoolTx.Hash,
					basis.onTxValidationPanic,
					func() error {
						return validate(tx, consumed, created, accounts)
					},
				) != nil {
					continue
				}
				measure, err := leiosEBTxMeasure(
					tx,
					refScriptSize,
					consumed,
					created,
					limits.caps.aggregateBounded,
				)
				if err != nil {
					continue
				}
				if !capacity.admitMeasured(uint64(len(blockTx)), measure) {
					// The endorser block is full. Stop rather than look
					// for a smaller transaction further on, as manifest
					// construction does: the selected prefix is a valid
					// closure, and a protocol-sized endorser block is
					// all one slot can announce.
					break
				}
				selected = append(selected, mempoolTx)
				for _, input := range tx.Consumed() {
					consumed[utxoref.ForInput(input)] = struct{}{}
				}
				for _, utxo := range tx.Produced() {
					created[utxoref.ForUtxo(utxo)] = utxo
				}
				accounts.Apply(tx)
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
	return selected, truncated, err
}

// leiosSelectionBasis is the ledger state an endorser-block selection pass
// validates against: the announcing ranking block's parent, plus the certified
// closure that ranking block applies. The zero value is an unpinned pass over
// the current ledger state with no closure.
type leiosSelectionBasis struct {
	speculative         bool
	preparedBodies      *[][]byte
	rankingBodies       *[][]byte
	rankingTransactions *[]MempoolTransaction
	rankingBlockBodies  *[][]byte
	slot                uint64
	receipt             *LeiosValidationReceipt
	// parentHash, when non-empty, is the hash the validation session's
	// ledger tip must equal.
	parentHash []byte
	// closure is the certified closure applied by the announcing ranking
	// block, or nil when it certifies nothing.
	closure *leiosCertifiedClosure
	// onTxValidationPanic, when non-nil, receives a panic recovered from
	// validating one candidate.
	onTxValidationPanic func(recovered any)
}

// leiosCertifiedClosure summarizes a certified endorser-block closure for
// selection: the ids of its transactions, and the transactions themselves in
// closure order, whose spent inputs, created outputs and account effects are
// part of the state the new endorser block extends.
type leiosCertifiedClosure struct {
	txIDs map[string]struct{}
	txs   []lcommon.Transaction
	raw   [][]byte
}

// newLeiosCertifiedClosure decodes the closure's block_transaction CBOR. The
// mempool keys transactions by transaction id (the body hash); the manifest
// references hash the full block_transaction bytes instead, so the ids are
// taken from the decoded transactions, never from the manifest.
func newLeiosCertifiedClosure(rawTxs [][]byte) (*leiosCertifiedClosure, error) {
	closure := &leiosCertifiedClosure{
		txIDs: make(map[string]struct{}, len(rawTxs)),
		raw:   rawTxs,
	}
	for i, raw := range rawTxs {
		tx, err := safedecode.DijkstraBlockTransaction(raw)
		if err != nil {
			return nil, fmt.Errorf(
				"decode certified closure transaction %d: %w",
				i,
				err,
			)
		}
		closure.txIDs[tx.Hash().String()] = struct{}{}
		closure.txs = append(closure.txs, tx)
	}
	return closure, nil
}

// applies reports whether the closure applies the transaction with this id.
func (c *leiosCertifiedClosure) applies(txID string) bool {
	if c == nil {
		return false
	}
	_, ok := c.txIDs[txID]
	return ok
}

// transactions returns the closure's transactions in closure order.
func (c *leiosCertifiedClosure) transactions() []lcommon.Transaction {
	if c == nil {
		return nil
	}
	return c.txs
}

// LeiosCertifiedClosureOverlays returns fresh selection overlays holding the
// effects of a certified closure's transactions, given in closure order: the
// inputs they consume, the outputs they create, and their account effects
// (reward withdrawals, certificates). An endorser block announced by the
// ranking block that certifies the closure extends its parent's state with
// these effects, so its candidates are validated against the parent state
// folded with these overlays.
func LeiosCertifiedClosureOverlays(txs []lcommon.Transaction) (
	consumed map[utxoref.Key]struct{},
	created map[utxoref.Key]lcommon.Utxo,
	accounts *utxoref.StateOverlay,
) {
	consumed = make(map[utxoref.Key]struct{}, len(txs)*2)
	created = make(map[utxoref.Key]lcommon.Utxo, len(txs)*2)
	accounts = utxoref.NewStateOverlay()
	applied := make(map[lcommon.Blake2b256]struct{}, len(txs))
	for _, tx := range txs {
		// Closure application records a repeated transaction's effects once.
		if _, repeated := applied[tx.Hash()]; repeated {
			continue
		}
		applied[tx.Hash()] = struct{}{}
		for _, input := range tx.Consumed() {
			consumed[utxoref.ForInput(input)] = struct{}{}
		}
		for _, utxo := range tx.Produced() {
			created[utxoref.ForUtxo(utxo)] = utxo
		}
		accounts.Apply(tx)
	}
	return consumed, created, accounts
}

// leiosEBTxMeasure measures tx against the aggregate bounds. It measures
// nothing when the caps carry none, so earlier eras need no resolver.
func leiosEBTxMeasure(
	tx lcommon.Transaction,
	refScriptSize TxRefScriptSizeFunc,
	consumed map[utxoref.Key]struct{},
	created map[utxoref.Key]lcommon.Utxo,
	bounded bool,
) (leiosEBMeasure, error) {
	if !bounded {
		return leiosEBMeasure{}, nil
	}
	exUnits, err := eras.DeclaredExUnits(tx)
	if err != nil {
		return leiosEBMeasure{}, err
	}
	if refScriptSize == nil {
		return leiosEBMeasure{}, errLeiosRefScriptMeasureUnavailable
	}
	refScriptBytes, err := refScriptSize(tx, consumed, created)
	if err != nil {
		return leiosEBMeasure{}, err
	}
	return leiosEBMeasure{
		exUnits:        exUnits,
		refScriptBytes: refScriptBytes,
	}, nil
}

// leiosEBCapsForSlot returns the endorser-block caps for slot: the operator
// caps bounded by the share of the capacity the protocol parameters in force
// at the slot allow that the producer currently forges with
// (effectiveLeiosEBCapsScaled). The scale is read here, per endorser block,
// and applies only to what this node forges: peers' endorser blocks are
// validated against the whole protocol capacity. False means capacity cannot
// be resolved and no endorser block may be announced.
func (f *BlockForger) leiosEBCapsForSlot(slot uint64) (leiosEBCaps, bool) {
	caps := leiosEBCaps{
		maxRefs:  f.forgeEBMaxTxRefs,
		maxBytes: f.forgeEBMaxBytes,
	}
	if f.eraParams == nil || isNilProtocolParamsProvider(f.eraParams) {
		return leiosEBCaps{}, false
	}
	pparams := f.eraParams.ProtocolParamsForSlot(slot)
	if f.ebCapacityScale == nil {
		return effectiveLeiosEBCaps(caps, pparams)
	}
	return effectiveLeiosEBCapsScaled(caps, pparams, f.ebCapacityScale())
}

// certifiedClosureForRebase resolves the certified closure a ranking block
// embedding ebHash's certificate applies.
func (f *BlockForger) certifiedClosureForRebase(
	ebHash lcommon.Blake2b256,
	ebSlot uint64,
) (*leiosCertifiedClosure, error) {
	rawTxs, ok := f.leiosCerts.CertifiedEndorserBlockTxs(ebHash, ebSlot)
	if !ok {
		return nil, errors.New("closure transactions not cached")
	}
	return newLeiosCertifiedClosure(rawTxs)
}

// leiosSelectionLimits bounds one endorser-block selection pass. The zero
// value imposes no bound, which is the behaviour every caller had before
// the slot deadline existed.
type leiosSelectionLimits struct {
	// now reads the wall clock. Nil falls back to time.Now.
	now func() time.Time
	// deadline, when non-zero, stops selection at the given instant and
	// builds the endorser block from what has already passed.
	deadline time.Time
	// caps stops selection once the next valid transaction would not fit
	// the endorser block. The zero value imposes no cap.
	caps leiosEBCaps
	// ranking is the Dijkstra ranking-block capacity. When present, the
	// prepared selection first fills the ranking block, then fills the
	// endorser block from the remaining ordered prefix.
	ranking *pparamsLimits
}

// expired reports whether the selection budget is gone.
func (l leiosSelectionLimits) expired() bool {
	if l.deadline.IsZero() {
		return false
	}
	now := l.now
	if now == nil {
		now = time.Now
	}
	return !now().Before(l.deadline)
}

// leiosEBCaps bounds the manifest a single endorser block may carry. The
// zero value imposes no cap, matching the behaviour before these existed.
// They are an independent backstop to the selection deadline: the deadline
// bounds elapsed time even when the slot clock cannot answer, while these
// keep construction cost and wire size bounded and may stop selection first.
type leiosEBCaps struct {
	// maxRefs caps the number of transaction references.
	maxRefs uint64
	// maxBytes caps the total size of the referenced transactions.
	maxBytes uint64
	// maxManifestBytes caps the encoded manifest, the size a ranking-block
	// header announces. Only the protocol parameters set it; see
	// effectiveLeiosEBCaps.
	maxManifestBytes uint64
	// aggregateBounded marks maxExUnits and maxRefScriptBytes as protocol
	// bounds. Zero is a real bound there, admitting only transactions that
	// cost nothing in the dimension, so it cannot double as the unlimited
	// sentinel the other caps use. Only the Dijkstra parameters set it.
	aggregateBounded bool
	// maxExUnits bounds the execution units summed over the referenced
	// transactions, memory and steps each.
	maxExUnits lcommon.ExUnits
	// maxRefScriptBytes bounds the reference-script bytes summed over the
	// referenced transactions.
	maxRefScriptBytes uint64
}

// buildLeiosEB assembles a LeiosEndorserBlock from mempool transactions.
// Transactions with invalid hex hashes, non-32-byte hashes, zero sizes,
// sizes exceeding uint32, or an encoding that is not a Dijkstra transaction
// are silently dropped. Returns an error only
// when no valid references remain after filtering.
func buildLeiosEB(
	txs []MempoolTransaction,
	caps leiosEBCaps,
) (
	cbor []byte,
	hash []byte,
	bodies [][]byte,
	err error,
) {
	capacity := leiosEBCapacity{caps: caps}
	// Preallocate for what the caps actually admit, not for the mempool:
	// the backstop has to bound construction memory too, or a deep
	// mempool still dictates the allocation for a manifest capped at a
	// handful of references.
	prealloc := len(txs)
	if caps.maxRefs > 0 && uint64(prealloc) > caps.maxRefs {
		prealloc = int(caps.maxRefs) // #nosec G115 -- bounded by prealloc above
	}
	// Every admitted transaction carries at least one byte, so the byte
	// cap bounds the reference count too. Without this a disabled
	// reference cap still preallocated for the whole mempool.
	if caps.maxBytes > 0 && uint64(prealloc) > caps.maxBytes {
		prealloc = int(
			caps.maxBytes,
		) // #nosec G115 -- bounded by prealloc above
	}
	refs := make([]lcommon.LeiosTransactionReference, 0, prealloc)
	// bodies holds each referenced transaction's block_transaction CBOR, in
	// the same order as refs, so the endorser block can serve them over
	// leios-fetch. A transaction dropped from refs (bad hash or size) is
	// dropped here too, keeping body i aligned with reference i.
	bodies = make([][]byte, 0, prealloc)
	for _, tx := range txs {
		// The manifest reference is content-addressed by (hash, size) over
		// the block_transaction bytes the endorser block serves, including
		// is_valid, so TransactionSize is the length of those bytes and
		// TransactionHash their hash, not the Cardano tx-id / body hash or
		// the mempool encoding. This matches the fetch-side validator
		// (validateLeiosEndorserBlockTxs) and Haskell reference nodes, so a
		// peer fetching a locally forged EB validates it instead of rejecting
		// every tx.
		if !validLeiosTransactionHash(tx.Hash) {
			continue
		}
		blockTx, convErr := leiosBlockTransactionCbor(tx.Cbor)
		if convErr != nil || !validLeiosTransactionSize(len(blockTx)) {
			continue
		}
		// Apply the manifest caps to references that would otherwise be
		// included. Stop rather than skip: the selected order is a valid
		// closure (a parent always precedes the descendants that spend
		// its outputs), and skipping a transaction to fit a smaller one
		// after it would leave a descendant referenced without its
		// parent.
		if !capacity.admit(uint64(len(blockTx))) {
			break
		}
		// Bounded above by the MaxUint32 check on len(blockTx) above. Kept
		// on one line so the directive stays attached to the conversion.
		size := uint32(len(blockTx)) // #nosec G115
		refs = append(refs, lcommon.LeiosTransactionReference{
			TransactionHash: lcommon.Blake2b256Hash(blockTx),
			TransactionSize: size,
		})
		bodies = append(bodies, blockTx)
	}
	if len(refs) == 0 {
		return nil, nil, nil, errNoValidTxRefs
	}
	eb := lcommon.LeiosEndorserBlock{TransactionReferences: refs}
	ebCbor, marshalErr := eb.MarshalCBOR()
	if marshalErr != nil {
		return nil, nil, nil, fmt.Errorf("marshal leios EB: %w", marshalErr)
	}
	h := lcommon.Blake2b256Hash(ebCbor)
	return ebCbor, h.Bytes(), bodies, nil
}

func validLeiosTransactionHash(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	// The decoded bytes are discarded; keep them on the stack.
	var raw [32]byte
	_, err := hex.Decode(raw[:], []byte(hash))
	return err == nil
}

func validLeiosTransactionReference(tx MempoolTransaction) bool {
	return validLeiosTransactionHash(tx.Hash) &&
		validLeiosTransactionSize(len(tx.Cbor))
}

// validLeiosTransactionSize reports whether n fits the manifest reference's
// 32-bit size field and is non-empty.
func validLeiosTransactionSize(n int) bool {
	return n > 0 && uint64(n) <= math.MaxUint32
}

// modeString returns a string representation of the forging mode.
func (f *BlockForger) modeString() string {
	switch f.mode {
	case ModeDev:
		return "dev"
	case ModeProduction:
		return "production"
	default:
		return "unknown"
	}
}

// ForgeForecastHorizonProvider is an optional extension of SlotClockProvider
// that supplies the stability window in slots: how far past the applied tip a
// ledger view can still be forecast. A slot clock without it leaves the
// forecast bound unevaluated.
type ForgeForecastHorizonProvider interface {
	StabilityWindow() uint64
}

// forecastHorizonSlots returns the stability window, or 0 when the slot clock
// does not supply one.
func (f *BlockForger) forecastHorizonSlots() uint64 {
	p, ok := f.slotClock.(ForgeForecastHorizonProvider)
	if !ok {
		return 0
	}
	return p.StabilityWindow()
}

// Values of the result label of dingo_forge_slot_battle_outcomes_total.
const (
	slotBattleWon  = "won"
	slotBattleLost = "lost"
)
