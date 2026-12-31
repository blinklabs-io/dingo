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
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"log/slog"
	"math"
	"runtime/debug"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	dingoversion "github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/vrf"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/crypto/blake2b"
)

// MempoolTransaction represents a transaction in the mempool.
type MempoolTransaction struct {
	Hash string
	Cbor []byte
	Type uint
	// Decoded may carry the transaction parsed while ordering a forging snapshot.
	// Its CBOR must match Cbor; otherwise the builder decodes Cbor itself.
	Decoded ledger.Transaction
	// ReferenceScriptsBytes is the transaction's non-distinct
	// reference-script size as the mempool measured it at admission. It
	// counts against the block's reference-script limit.
	ReferenceScriptsBytes uint64
}

// MempoolProvider provides access to mempool transactions.
type MempoolProvider interface {
	Transactions() []MempoolTransaction
}

// ProtocolParamsProvider provides access to protocol parameters.
type ProtocolParamsProvider interface {
	GetCurrentPParams() lcommon.ProtocolParameters
	// ProtocolParamsForSlot returns the pparams that should govern a
	// block forged at the given slot. When the slot is in an epoch
	// beyond a scheduled fork that has not yet been applied to the
	// in-memory ledger state, the returned pparams are the
	// post-fork pparams. The forger uses this to produce
	// era-correct blocks at fork boundaries.
	// Returns nil when the slot's protocol parameters cannot be resolved.
	ProtocolParamsForSlot(slot uint64) lcommon.ProtocolParameters
}

// ChainTipProvider provides access to the current chain tip.
type ChainTipProvider interface {
	Tip() ochainsync.Tip
}

// ChainTipSigningProvider binds a callback to the chain-tip lock. Production
// chain implementations use this to keep the parent snapshot stable through
// header encoding and KES signing. Providers that do not implement it retain
// the best-effort final tip check for compatibility with embedders.
type ChainTipSigningProvider interface {
	WithTip(func(ochainsync.Tip) error) error
}

// ChainTipHeaderSigningProvider binds signing to one coherent selected-block
// and crypto-verified queued-header snapshot. Signing proceeds when the header
// frontier equals the selected tip or is one block in flight
// (headerFrontierInFlight).
type ChainTipHeaderSigningProvider interface {
	WithTipAndHeader(func(ochainsync.Tip, ochainsync.Tip) error) error
}

// ChainTipRelationProvider evaluates ancestry against one primary-chain
// snapshot. Production forging uses it to bind the parent to the ledger tip.
type ChainTipRelationProvider interface {
	TipRelation(ocommon.Point) (ochainsync.Tip, uint64, bool, error)
}

// AppliedTipProvider exposes the exact ledger tip and security parameter used
// to bound the primary-chain ancestry check during block assembly.
type AppliedTipProvider interface {
	ForgeTipSnapshot() (ochainsync.Tip, int)
}

// EpochNonceProvider provides the epoch nonce for VRF proof generation.
type EpochNonceProvider interface {
	// CurrentEpoch returns the current epoch number.
	CurrentEpoch() uint64
	// EpochForSlot returns the epoch containing the given slot.
	EpochForSlot(slot uint64) (uint64, error)
	// EpochNonce returns the nonce for the given epoch.
	EpochNonce(context.Context, uint64) []byte
}

// TxValidator re-validates a transaction against the current ledger
// state at block assembly time. This catches transactions whose
// inputs have been consumed since they entered the mempool, protocol
// parameter changes, or other state mutations that invalidate
// previously-accepted transactions.
type TxValidator interface {
	ValidateTx(tx ledger.Transaction) error
	// ValidateTxWithOverlay re-validates with intra-block UTxO state:
	// consumedUtxos are inputs spent by earlier txs in the same block
	// (double-spend guard), createdUtxos are outputs produced by those
	// txs (enables spending intra-block outputs).
	ValidateTxWithOverlay(
		tx ledger.Transaction,
		consumedUtxos map[utxoref.Key]struct{},
		createdUtxos map[utxoref.Key]lcommon.Utxo,
		accounts *utxoref.StateOverlay,
	) error
}

type TxValidationFunc = func(
	tx ledger.Transaction,
	consumedUtxos map[utxoref.Key]struct{},
	createdUtxos map[utxoref.Key]lcommon.Utxo,
	accounts *utxoref.StateOverlay,
) error

// TxValidationSessionProvider pins an ordered validation pass to one ledger
// publication and repeatable-read transaction. LedgerState implements it.
type TxValidationSessionProvider interface {
	WithTxValidationSession(context.Context, func(
		validate TxValidationFunc,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error) error
}

// TxRefScriptSizeFunc measures the reference-script bytes tx consumes,
// resolving its top-level inputs and reference inputs, not those of its
// sub-transactions, through the same overlay TxValidationFunc reads, so
// outputs created by earlier selected transactions count. Call it after the
// transaction passed validation and before its effects enter the overlay.
type TxRefScriptSizeFunc = func(
	tx ledger.Transaction,
	consumedUtxos map[utxoref.Key]struct{},
	createdUtxos map[utxoref.Key]lcommon.Utxo,
) (uint64, error)

// LeiosSelectionOverlays are the overlays an endorser-block selection pass
// validates its candidates against and extends with each selected one.
type LeiosSelectionOverlays struct {
	Consumed map[utxoref.Key]struct{}
	Created  map[utxoref.Key]lcommon.Utxo
	Accounts *utxoref.StateOverlay
}

// LeiosSelectionSessionProvider opens the validation session endorser-block
// selection needs: transaction validation plus the reference-script measure
// of the protocol's per-endorser-block bound. A non-empty parentHash pins the
// session as ParentPinnedTxValidationSessionProvider does. closure is the
// certified closure, in closure order, the announcing ranking block applies;
// fn receives overlays seeded with the effects of those closure transactions
// the session's ledger state does not already hold, the set a peer applies.
// LedgerState implements it.
type LeiosSelectionSessionProvider interface {
	WithLeiosSelectionSession(
		ctx context.Context,
		parentHash []byte,
		closure []lcommon.Transaction,
		fn func(
			validate TxValidationFunc,
			refScriptSize TxRefScriptSizeFunc,
			stillCurrent func() bool,
			overlays LeiosSelectionOverlays,
		) error,
	) error
}

// SlotTxValidationSessionProvider pins validation to the ledger state ticked
// to slot. LedgerState implements it for block construction, where the forge
// slot may be in the epoch after the latest applied block.
type SlotTxValidationSessionProvider interface {
	WithTxValidationSessionAtSlot(context.Context, uint64, func(
		validate TxValidationFunc,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error) error
}

var errTxValidationSnapshotChanged = errors.New(
	"transaction validation snapshot changed",
)

// ParentPinnedTxValidationSessionProvider opens a validation session only
// when the ledger tip is parentHash, the block the caller builds on. A session
// whose tip is anything else returns an error wrapping
// ErrTxValidationParentMismatch without calling fn. LedgerState implements it.
//
// Endorser-block selection uses it: an announced endorser block must be a
// valid extension of the state its ranking block leaves, and the forger builds
// on the primary chain tip while the tip gates let the ledger trail that tip
// by a short apply backlog. Validating against the trailing state would miss
// the effects of the unapplied blocks, including certified closures they
// apply, and could select transactions those blocks already applied.
type ParentPinnedTxValidationSessionProvider interface {
	WithTxValidationSessionAtParent(
		ctx context.Context,
		parentHash []byte,
		fn func(
			validate TxValidationFunc,
			stillCurrent func() bool,
			commitIfCurrent func(func() error) (bool, error),
		) error,
	) error
}

// ErrTxValidationParentMismatch reports a parent-pinned validation session
// whose ledger tip is not the requested parent.
var ErrTxValidationParentMismatch = errors.New(
	"transaction validation ledger tip is not the block parent",
)

// errLeiosRefScriptMeasureUnavailable reports that selection must bound
// reference-script bytes but the validator cannot measure them.
var errLeiosRefScriptMeasureUnavailable = errors.New(
	"validator cannot measure reference-script size",
)

// withLeiosSelectionSession runs fn in a validation session pinned to
// parentHash when the validator supports pinning and parentHash is known, and
// in an ordinary session otherwise. fn receives the reference-script measure
// when the validator provides one. When needMeasure is set and it cannot, the
// session fails rather than select without the bound.
func withLeiosSelectionSession(ctx context.Context,
	validator TxValidator,
	parentHash []byte,
	closure []lcommon.Transaction,
	needMeasure bool,
	fn func(
		TxValidationFunc,
		TxRefScriptSizeFunc,
		func() bool,
		LeiosSelectionOverlays,
	) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if provider, ok := validator.(LeiosSelectionSessionProvider); ok {
		return provider.WithLeiosSelectionSession(
			ctx, parentHash, closure, fn,
		)
	}
	if needMeasure {
		return errLeiosRefScriptMeasureUnavailable
	}
	unmeasured := func(validate TxValidationFunc, current func() bool) error {
		// A validator without a ledger session cannot tell which closure
		// transactions the ledger holds, so it applies them all.
		consumed, created, accounts := LeiosCertifiedClosureOverlays(closure)
		return fn(validate, nil, current, LeiosSelectionOverlays{
			Consumed: consumed,
			Created:  created,
			Accounts: accounts,
		})
	}
	if len(parentHash) > 0 {
		if provider, ok := validator.(ParentPinnedTxValidationSessionProvider); ok {
			return provider.WithTxValidationSessionAtParent(ctx,
				parentHash,
				func(
					validate TxValidationFunc,
					stillCurrent func() bool,
					_ func(func() error) (bool, error),
				) error {
					return unmeasured(validate, stillCurrent)
				},
			)
		}
	}
	return withTxValidationSession(ctx, validator, unmeasured)
}

// blockSelectionConstraints carries per-attempt limits from the forge loop
// into block construction. The zero value is the unconstrained build the
// exported BuildBlock entrypoints have always performed.
type blockSelectionConstraints struct {
	// emptyBody builds a block with no mempool transactions at all, other
	// than a prepared Leios ranking prefix, which is carried unvalidated
	// so the announced endorser block stays announceable. The
	// forge loop sets it as a last resort when no selection pass could
	// complete against a stable snapshot inside the slot: a
	// transaction-free block still extends the chain, still counts as
	// this pool's block for the slot, and still carries the Leios
	// payload, whereas an abandoned slot yields nothing.
	emptyBody bool

	// deadline, when non-zero, stops transaction selection at the given
	// instant and forges whatever has been selected so far. Every
	// candidate costs a full ledger re-validation, so an unbounded pass
	// over a large mempool runs well past the slot it is building for --
	// and every ledger publication inside that window invalidates the
	// whole candidate. Truncating is safe: the transactions already
	// selected were all validated against the same pinned snapshot.
	deadline time.Time

	// now reads the clock deadline is measured against. The forge loop
	// supplies its own, so the loop and the builder never disagree about
	// whether the slot budget is spent. Required when deadline is set.
	now func() time.Time
}

// deadlineReached reports whether selection has run out of slot time. The
// zero deadline never expires.
func (c blockSelectionConstraints) deadlineReached() bool {
	return !c.deadline.IsZero() && !c.now().Before(c.deadline)
}

func withTxValidationSession(ctx context.Context,
	validator TxValidator,
	fn func(TxValidationFunc, func() bool) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if provider, ok := validator.(TxValidationSessionProvider); ok {
		return provider.WithTxValidationSession(ctx, func(
			validate TxValidationFunc,
			stillCurrent func() bool,
			_ func(func() error) (bool, error),
		) error {
			return fn(validate, stillCurrent)
		})
	}
	return fn(validator.ValidateTxWithOverlay, func() bool { return true })
}

func withTxValidationSessionAtSlot(
	ctx context.Context,
	validator TxValidator,
	slot uint64,
	fn func(TxValidationFunc, func() bool) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if provider, ok := validator.(SlotTxValidationSessionProvider); ok {
		return provider.WithTxValidationSessionAtSlot(ctx, slot, func(
			validate TxValidationFunc,
			stillCurrent func() bool,
			_ func(func() error) (bool, error),
		) error {
			return fn(validate, stillCurrent)
		})
	}
	return withTxValidationSession(ctx, validator, fn)
}

// DefaultBlockBuilder implements BlockBuilder using LedgerState components.
type DefaultBlockBuilder struct {
	logger          *slog.Logger
	mempool         MempoolProvider
	pparamsProvider ProtocolParamsProvider
	chainTip        ChainTipProvider
	epochNonce      EpochNonceProvider
	creds           *PoolCredentials
	txValidator     TxValidator
	// Legacy chains may still use the old Praos body until Leios data requires
	// the extension; current Dijkstra always signs the twelve-field body.
	leiosHeaderExtension      bool
	dijkstraLegacyPraosHeader bool
	protocolMinor             uint64
	opCertChain               OpCertIntroductionChecker
	vrfFree                   bool
	// onTxValidationPanic receives a panic recovered from re-validating one
	// transaction. It logs it until NewBlockForger replaces it with the
	// forger's reporter, which also counts it.
	onTxValidationPanic func(recovered any)
}

// OpCertIntroductionChecker tells the forger whether the chain ending at
// parentHash already holds an introduction of an operational certificate,
// which lets a header under operational certificate reuse omit the cold key
// and signature. It must apply the rule validators apply to a header that
// omits them.
type OpCertIntroductionChecker interface {
	OpCertIntroducedOnChain(
		ctx context.Context,
		parentHash []byte,
		pool lcommon.PoolKeyHash,
		hot []byte,
		seq, period uint64,
	) (bool, error)
}

// BlockBuilderConfig holds configuration for the DefaultBlockBuilder.
type BlockBuilderConfig struct {
	Logger          *slog.Logger
	Mempool         MempoolProvider
	PParamsProvider ProtocolParamsProvider
	ChainTip        ChainTipProvider
	EpochNonce      EpochNonceProvider
	Credentials     *PoolCredentials
	// TxValidator optionally re-validates each transaction against
	// the current ledger state before including it in a block.
	// When nil, ledger-level re-validation is skipped (but
	// intra-block double-spend detection still applies).
	TxValidator TxValidator
	// LeiosHeaderExtension forces the twelve-field header on a legacy chain
	// when it carries the Leios prototype. Current Dijkstra always uses it.
	LeiosHeaderExtension bool
	// DijkstraLegacyPraosHeader preserves the ten-field header body only for
	// an exact historical chain selected by its canonical configuration.
	DijkstraLegacyPraosHeader bool
	// CIP0203Enabled includes the linker-populated Dingo release version.
	CIP0203Enabled bool
	// OpCertChain decides, under operational certificate reuse, whether the
	// selected chain already holds the pool's certificate. Without it every
	// header carries the cold key and signature, which is always valid.
	OpCertChain OpCertIntroductionChecker
	// VRFFree forges Praos headers with an empty VRF key, output and proof,
	// for a network whose leader schedule is public. It is refused for a
	// TPraos era, which has no such header.
	VRFFree bool
}

// NewDefaultBlockBuilder creates a new DefaultBlockBuilder.
func NewDefaultBlockBuilder(
	cfg BlockBuilderConfig,
) (*DefaultBlockBuilder, error) {
	if cfg.Mempool == nil {
		return nil, errors.New("mempool provider is required")
	}
	if cfg.PParamsProvider == nil {
		return nil, errors.New("protocol params provider is required")
	}
	if cfg.ChainTip == nil {
		return nil, errors.New("chain tip provider is required")
	}
	if cfg.EpochNonce == nil {
		return nil, errors.New("epoch nonce provider is required")
	}
	if cfg.Credentials == nil {
		return nil, errors.New("pool credentials are required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	minor, err := dingoversion.HeaderProtocolMinor(cfg.CIP0203Enabled)
	if err != nil {
		return nil, err
	}
	return &DefaultBlockBuilder{
		protocolMinor:   minor,
		logger:          cfg.Logger,
		mempool:         cfg.Mempool,
		pparamsProvider: cfg.PParamsProvider,
		chainTip:        cfg.ChainTip,
		epochNonce:      cfg.EpochNonce,
		creds:           cfg.Credentials,
		txValidator:     cfg.TxValidator,

		leiosHeaderExtension:      cfg.LeiosHeaderExtension,
		dijkstraLegacyPraosHeader: cfg.DijkstraLegacyPraosHeader,
		opCertChain:               cfg.OpCertChain,
		vrfFree:                   cfg.VRFFree,
		onTxValidationPanic: func(recovered any) {
			cfg.Logger.Error(
				"transaction validation panic recovered",
				"component", "forging",
				"panic", recovered,
				"stack", string(debug.Stack()),
			)
		},
	}, nil
}

// setTxValidationPanicReporter replaces the reporter of re-validation panics.
// It must be called before the first build.
func (b *DefaultBlockBuilder) setTxValidationPanicReporter(
	report func(recovered any),
) {
	b.onTxValidationPanic = report
}

// BuildBlock creates a new block for the given slot, extending the live chain
// tip. Returns the block and its CBOR encoding.
// TxValidationSettledChan forwards the TxValidator's settled channel, so the
// forger can wait out a ledger transition that made selection stale. It
// returns nil when the TxValidator cannot report one.
func (b *DefaultBlockBuilder) TxValidationSettledChan() <-chan struct{} {
	settler, ok := b.txValidator.(txValidationSettler)
	if !ok {
		return nil
	}
	return settler.TxValidationSettledChan()
}

func (b *DefaultBlockBuilder) BuildBlock(ctx context.Context,
	slot uint64,
	kesPeriod uint64,
) (ledger.Block, []byte, error) {
	generation := b.creds.acquireCredentialGeneration()
	defer generation.release()
	return b.buildBlock(ctx,
		slot,
		kesPeriod,
		LeiosBlockData{},
		generation,
		blockSelectionConstraints{},
		nil,
	)
}

// BuildBlockOnContext creates a new block on an explicitly named parent
// instead of the live chain tip. See BlockContext.
//
// leios must be empty: an equal-slot alternative is a plain ranking block, and
// a non-empty value is rejected rather than carried. The block also carries no
// mempool transactions, because no validator here can select them against the
// state at blockCtx.Parent. Both are explained at their guards in buildBlock.
func (b *DefaultBlockBuilder) BuildBlockOnContext(ctx context.Context,
	slot uint64,
	kesPeriod uint64,
	leios LeiosBlockData,
	blockCtx BlockContext,
) (ledger.Block, []byte, error) {
	generation := b.creds.acquireCredentialGeneration()
	defer generation.release()
	return b.buildBlock(ctx,
		slot,
		kesPeriod,
		leios,
		generation,
		blockSelectionConstraints{},
		&blockCtx,
	)
}

// BlockForger.buildBlock discovers the Leios capability with a runtime type
// assertion on the BlockBuilder it was handed and fails the forge when it
// misses, so drift in BuildBlockWithLeios would break Leios forging at forge
// time rather than at build time. Unlike the session-provider assertion above
// this one is loud, but it is the same class of defect the guard prevents.
var (
	_ LeiosBlockBuilder                = (*DefaultBlockBuilder)(nil)
	_ AlternativeBlockBuilder          = (*DefaultBlockBuilder)(nil)
	_ credentialGenerationBlockBuilder = (*DefaultBlockBuilder)(nil)
)

// BuildBlockWithLeios creates a Dijkstra block with Leios prototype
// announcement or certificate data committed into the block body/header.
func (b *DefaultBlockBuilder) BuildBlockWithLeios(ctx context.Context,
	slot uint64,
	kesPeriod uint64,
	leios LeiosBlockData,
) (ledger.Block, []byte, error) {
	generation := b.creds.acquireCredentialGeneration()
	defer generation.release()
	return b.buildBlock(ctx,
		slot,
		kesPeriod,
		leios,
		generation,
		blockSelectionConstraints{},
		nil,
	)
}

func (b *DefaultBlockBuilder) buildBlockWithCredentialGeneration(
	ctx context.Context,
	slot uint64,
	kesPeriod uint64,
	leios LeiosBlockData,
	generation *credentialGeneration,
	constraints blockSelectionConstraints,
	blockCtx *BlockContext,
) (ledger.Block, []byte, error) {
	return b.buildBlock(ctx,
		slot,
		kesPeriod,
		leios,
		generation,
		constraints,
		blockCtx,
	)
}

// errParentChangedDuringBuild indicates the chain tip moved while
// transactions were being selected for a block, after the block's
// prevHash/blockNumber had already been fixed to the previously-current
// tip. Returned instead of signing and handing back a block that chain
// adoption would reject anyway once it re-checks the parent.
var errParentChangedDuringBuild = errors.New(
	"selected parent changed during block assembly",
)

// errParentSlotNotBelowBlock indicates the resolved parent does not sit
// strictly below the slot being forged. Praos requires strictly increasing
// slots and ledger.validateBlockOrder enforces it, so such a block would be
// rejected after signing -- by this node and by every peer. The live-tip path
// hits this exactly when the tip already holds the slot being forged, which is
// the contested case an explicit BlockContext exists to serve.
// errParentSlotNotBelowBlock indicates that a normal live-tip block would
// name a parent at the same or a later slot. Such a block is invalid under
// Praos slot ordering; equal-slot alternatives must use their explicit
// predecessor context rather than the live tip.
var errParentSlotNotBelowBlock = errors.New(
	"parent slot is not below the forged slot",
)

// errLeiosDataOnAlternative indicates Leios data was supplied together with an
// explicit block context. An equal-slot alternative is a plain ranking block:
// see the guard in buildBlock for why certificate and announcement data
// resolved against the live tip cannot be carried by a block that does not
// build on it.
var errLeiosDataOnAlternative = errors.New(
	"an alternative block cannot carry leios data",
)

// tipsEqual reports whether two chain tips reference the same point and
// block number. Slot and hash are both required: a rollback can restore a
// prior slot, and two forged blocks never share a hash.
func tipsEqual(a, b ochainsync.Tip) bool {
	return a.Point.Slot == b.Point.Slot &&
		a.BlockNumber == b.BlockNumber &&
		bytes.Equal(a.Point.Hash, b.Point.Hash)
}

func pointsEqual(a, b ocommon.Point) bool {
	return a.Slot == b.Slot && bytes.Equal(a.Hash, b.Hash)
}

func (b *DefaultBlockBuilder) buildBlock(ctx context.Context,
	slot uint64,
	kesPeriod uint64,
	leios LeiosBlockData,
	credentials *credentialGeneration,
	constraints blockSelectionConstraints,
	blockCtx *BlockContext,
) (ledger.Block, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// Keep the protocol lifetime guard inside the generation-backed path so
	// both exported builder entrypoints and BlockForger fail before reading the
	// mempool, chain state, VRF key, or Leios inputs.
	if err := credentials.validateKESPeriod(kesPeriod); err != nil {
		return nil, nil, fmt.Errorf(
			"cannot build block outside operational certificate lifetime: %w",
			err,
		)
	}
	// Evolve both the selected snapshot and the still-current owner before any
	// provider callback. The snapshot remains independently usable while a
	// callback reloads credentials; a changed owner generation is rejected
	// before the resulting block can escape this method.
	if err := credentials.updateKESPeriod(kesPeriod); err != nil {
		return nil, nil, fmt.Errorf("failed to update KES period: %w", err)
	}

	// Get current chain tip
	endContext := beginForgePhase(ctx, "block.forge.context")
	defer endContext()
	currentTip := b.chainTip.Tip()

	// Resolve the block context: the parent this block names and the block
	// number it carries. Default (blockCtx nil) is to extend the live tip.
	parentPoint := currentTip.Point

	// Block numbers are 0-indexed in Cardano: the first block after
	// genesis is BlockNo 0. When the tip is genesis (empty hash), the
	// chain has no blocks yet so the next block number is 0.
	isGenesis := len(currentTip.Point.Hash) == 0
	if blockCtx == nil && !isGenesis && slot <= currentTip.Point.Slot {
		return nil, nil, fmt.Errorf(
			"%w: parent slot %d, block slot %d",
			errParentSlotNotBelowBlock,
			currentTip.Point.Slot,
			slot,
		)
	}

	var nextBlockNumber uint64
	if !isGenesis {
		if currentTip.BlockNumber == math.MaxUint64 {
			return nil, nil, errors.New(
				"block number overflow: chain tip is at max uint64",
			)
		}
		nextBlockNumber = currentTip.BlockNumber + 1
	}

	// An explicit context replaces both, naming the contested tip's
	// predecessor as parent and reusing the contested tip's block number --
	// ouroboros-consensus mkCurrentBlockContext's EQ branch, which forges
	// "an alternative to @hdr@: same block no and same predecessor".
	if blockCtx != nil {
		// An alternative is a plain ranking block. Leios data is resolved
		// against "the parent", which the providers answer from the live tip
		// -- here the rival, which is precisely the block this one does not
		// build on. A certificate selected that way certifies an endorser
		// block announced by a chain this block is not on, and a new
		// announcement would introduce an endorser block whose announcing
		// chain may be the one that loses the battle. The forger already
		// omits both; refuse here too so the exported entrypoint cannot be
		// called into that state.
		if !leios.empty() {
			return nil, nil, errLeiosDataOnAlternative
		}
		// The candidate only makes sense against the tip it was derived
		// from. If the chain has already moved, the contest is over;
		// abandon before doing any work rather than after signing.
		if !tipsEqual(currentTip, blockCtx.Rival) {
			return nil, nil, fmt.Errorf(
				"%w: contested tip %x/%d is no longer the chain tip (%x/%d)",
				errParentChangedDuringBuild,
				blockCtx.Rival.Point.Hash,
				blockCtx.Rival.BlockNumber,
				currentTip.Point.Hash,
				currentTip.BlockNumber,
			)
		}
		if len(blockCtx.Parent.Hash) == 0 {
			return nil, nil, errors.New(
				"explicit block context requires a resolved parent",
			)
		}
		parentPoint = blockCtx.Parent
		nextBlockNumber = blockCtx.BlockNumber
		isGenesis = false
	}
	if err := b.checkAppliedTipRelation(
		currentTip,
		parentPoint,
		blockCtx != nil,
	); err != nil {
		return nil, nil, err
	}

	// Whichever way the parent was resolved, it must sit strictly below the
	// slot being forged. See errParentSlotNotBelowBlock.
	if !isGenesis && parentPoint.Slot >= slot {
		return nil, nil, fmt.Errorf(
			"%w: parent slot %d, forged slot %d",
			errParentSlotNotBelowBlock,
			parentPoint.Slot,
			slot,
		)
	}

	// Get protocol parameters for the slot being forged. For a slot
	// past the next epoch boundary these are the parameters of the era
	// the ledger enters there, so the first block of a new era is
	// forged in that era before the rollover has run.
	pparams := b.pparamsProvider.ProtocolParamsForSlot(slot)
	if pparams == nil {
		return nil, nil, errors.New("failed to get protocol parameters")
	}

	// Read pparams limits via per-era dispatch. The pparams type
	// drives the block layout (Shelley/Allegra/Mary/Alonzo run
	// TPraos; Babbage/Conway run Praos).
	limits, err := extractPParamsLimits(pparams)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build block: %w", err)
	}
	if limits.era != eraDijkstra && !leios.empty() {
		return nil, nil, errors.New(
			"leios block data requires Dijkstra protocol parameters",
		)
	}
	leiosCert, err := dijkstraLeiosCertificateForBlock(leios.Certificate)
	if err != nil {
		return nil, nil, err
	}

	var (
		// An empty Dijkstra transaction array must encode as 0x80, not null.
		transactions           = []cbor.RawMessage{}
		transactionBodies      []cbor.RawMessage
		transactionWitnessSets []cbor.RawMessage
		transactionMetadataSet map[uint]cbor.RawMessage
		invalidTransactions    = []uint{}
		blockSize              uint64
		encodedBodySize        segmentedBodySize
		// dijkstraBodySize is the exact encoded size of the Dijkstra
		// block body holding the transactions selected so far. Appending
		// one more transaction can only add to it -- at least the
		// element's own bytes, plus any growth in the array header -- so
		// it is the lower bound a candidate is screened against before
		// anything expensive runs.
		dijkstraBodySize uint64
		totalExUnits     lcommon.ExUnits
		maxTxSize        = limits.maxTxSize
		maxBlockSize     = limits.maxBlockSize
		maxExUnits       = limits.maxExUnits
	)
	// totalRefScripts sums the selected transactions' admission
	// measures. That measure resolves every input and reference
	// input against the pool's view, so it is never below what the
	// ledger's block rule counts for a transaction that passed
	// re-validation, and the sum keeps the block within the rule.
	var totalRefScripts uint64
	if limits.era != eraDijkstra {
		// Earlier eras encode body, witness, and metadata components
		// separately, including empty arrays and maps.
		transactionBodies = []cbor.RawMessage{}
		transactionWitnessSets = []cbor.RawMessage{}
		transactionMetadataSet = make(map[uint]cbor.RawMessage)
	}

	b.logger.Debug(
		"protocol parameter limits",
		"component", "forging",
		"max_tx_size", maxTxSize,
		"max_block_size", maxBlockSize,
		"max_ex_units", maxExUnits,
	)

	// Decide whether this block can carry transactions at all before
	// asking the mempool for any. Taking the snapshot is not free -- on a
	// large or DAG-backed mempool that single call can consume what is
	// left of the slot -- and the empty-body fallback in particular runs
	// only because the slot budget has already run out.
	var mempoolTxs []MempoolTransaction
	boundRefScripts := false
	endContext()
	endSnapshot := beginForgePhase(ctx, "block.forge.mempool_snapshot")
	switch {
	case constraints.emptyBody:
		// Empty-body fallback: no selection pass could complete against
		// a stable snapshot inside the slot, so the block is built from
		// the current tip with no mempool transactions rather than not
		// at all. A prepared ranking prefix was already selected and
		// validated together with the announced endorser block, so it is
		// carried as-is, without re-validation, and the announcement
		// survives only if the whole prefix does (checked after
		// selection below).
		if blockCtx == nil && leiosCert == nil &&
			leios.Announcement != nil &&
			leios.rankingTransactions != nil {
			mempoolTxs = cloneMempoolTransactions(
				leios.rankingTransactions,
			)
		}
	case blockCtx != nil:
		// Application can move from the shared parent to the rival during
		// construction. Keep siblings transaction-free until selection
		// can stay pinned to the shared parent across that transition.
	case leiosCert != nil:
		// A prototype CertRB carries the Leios certificate and no Dijkstra
		// transactions; node-to-client later inlines the certified EB txs.
	case leios.Announcement != nil:
		// The production forger partitions one ordered, revalidated mempool
		// snapshot: this exact prefix belongs to the ranking block and the
		// announced endorser block contains the following prefix. A nil slice
		// means no such partition was supplied, so custom callers retain the
		// safe transaction-free behavior instead of independently selecting
		// transactions that may also be in the endorser block.
		if leios.rankingTransactions != nil {
			mempoolTxs = cloneMempoolTransactions(
				leios.rankingTransactions,
			)
		}
	default:
		mempoolTxs = b.mempool.Transactions()
		// A prepared ranking prefix was bounded by the exact block
		// measure when it was partitioned; mempool candidates are bounded
		// here by their admission measures.
		boundRefScripts = limits.era.limitsRefScripts()
	}
	if tracing.Enabled() {
		endSnapshot(attribute.Int("mempool.snapshot_count", len(mempoolTxs)))
	}
	b.logger.Debug(
		"found transactions in mempool",
		"component", "forging",
		"tx_count", len(mempoolTxs),
	)

	// Track UTxO inputs consumed by transactions already selected
	// for this block. This detects intra-block double-spends where
	// two mempool transactions attempt to spend the same UTxO.
	consumedInputs := make(map[utxoref.Key]struct{})
	// Track UTxO outputs created by already-selected transactions.
	// Passed to ValidateTxWithOverlay so later transactions in the
	// same block can spend outputs from earlier intra-block txs.
	createdOutputs := make(map[utxoref.Key]lcommon.Utxo)
	// Track reward-account effects of already-selected transactions so a
	// later transaction is validated against the balances they leave.
	pendingAccounts := utxoref.NewStateOverlay()

	// selectTransactions iterates mempoolTxs and adds them to the block
	// candidate lists (closed over below) until a limit is hit. It runs
	// inside withTxValidationSession so every transaction is re-validated
	// against the same pinned ledger snapshot and repeatable-read
	// transaction — not a fresh one per call — and a ledger publication
	// observed mid-loop rejects the whole candidate instead of yielding a
	// block built from transactions checked against different generations.
	//
	// Both stillCurrent and the slot deadline are consulted before every
	// candidate rather than only once at the end, and stillCurrent once
	// more after the loop for a publication landing during the final
	// candidate's re-validation. Re-validation costs
	// milliseconds per transaction, so a pass over a large mempool runs
	// for seconds: checking only at the end meant a producer kept paying
	// for validations against a snapshot that had already been superseded
	// and then threw the entire pass away.
	selectTransactions := func(
		validate TxValidationFunc,
		stillCurrent func() bool,
	) error {
		endSelection := beginForgePhase(ctx, "block.forge.select")
		defer endSelection()
		var txInputKeys []utxoref.Key
		if limits.era == eraDijkstra {
			// Base the cheap screen on the encoded size of an empty
			// body rather than on zero, so it accounts for the body
			// wrapper the transactions sit inside. Without it a
			// transaction the size of the whole budget looks like it
			// fits and pays for a re-validation to find out otherwise.
			emptyBodyCbor, encodeErr := encodeDijkstraBlockBodyCbor(
				[]cbor.RawMessage{},
				nil,
			)
			if encodeErr != nil {
				return fmt.Errorf(
					"failed to encode empty Dijkstra block body: %w",
					encodeErr,
				)
			}
			dijkstraBodySize = uint64(len(emptyBodyCbor))
		}
		for _, mempoolTx := range mempoolTxs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !stillCurrent() {
				// A ledger publication landed mid-pass. Every
				// transaction validated from here on would be checked
				// against a superseded generation and the candidate
				// rejected anyway, so stop now and let the forge loop
				// re-select against the state that publication
				// produced.
				return errTxValidationSnapshotChanged
			}
			if constraints.deadlineReached() {
				// Out of slot time. The transactions selected so far
				// were all validated against the same pinned snapshot,
				// so forging them is correct; continuing would produce
				// a fuller block after the slot it belongs to has
				// passed.
				b.logger.Info(
					"transaction selection stopped at the slot deadline",
					"component", "forging",
					"slot", slot,
					"selected_tx_count", len(transactions),
					"mempool_tx_count", len(mempoolTxs),
				)
				break
			}
			// Use raw CBOR from the mempool transaction
			txCbor := mempoolTx.Cbor
			txSize := uint64(len(txCbor))

			// Check MaxTxSize limit
			if txSize > maxTxSize {
				b.logger.Debug(
					"skipping transaction - exceeds MaxTxSize",
					"component", "forging",
					"tx_size", txSize,
					"max_tx_size", maxTxSize,
				)
				continue
			}

			// Use the transaction parsed during fee-density ordering when it
			// belongs to these bytes; otherwise decode via the mempool's tag. The typed
			// instance is used only for in-memory inspection (Inputs,
			// Witnesses, AuxiliaryData) — its raw body / witness CBOR
			// is what gets stitched into the block below.
			fullTx := mempoolTx.Decoded
			var err error
			if fullTx != nil && (fullTx.Type() != int(mempoolTx.Type) ||
				!bytes.Equal(fullTx.Cbor(), mempoolTx.Cbor)) {
				fullTx = nil
			}
			if fullTx == nil {
				fullTx, err = decodeMempoolTx(mempoolTx)
			}
			if err != nil {
				b.logger.Debug(
					"failed to decode full transaction, skipping",
					"component", "forging",
					"error", err,
				)
				continue
			}

			// Encode the transaction's block forms and apply the
			// exact block-body size limit before re-validating it.
			// Re-validation is the expensive step by orders of
			// magnitude, so a candidate that cannot fit must not pay
			// for it: that cost is what makes the selection window
			// long enough for a ledger publication to land inside it.
			// Splitting at the byte level keeps block assembly era-
			// agnostic: we don't need typed body / witness slices once
			// we have the canonical encoded forms. fullTx.Cbor() returns
			// the original mempool bytes (preserved via the gouroboros
			// types' DecodeStoreCbor / SetCborReference machinery);
			// Dijkstra normalizes those bytes before placing the tx inline
			// in the block body.
			fullTxCbor := fullTx.Cbor()
			parts, partCount, extractErr := splitTxCborParts(fullTxCbor)
			if extractErr != nil {
				b.logger.Debug(
					"failed to split tx CBOR into body+witnesses, skipping",
					"component", "forging",
					"tx_hash", mempoolTx.Hash,
					"error", extractErr,
				)
				continue
			}
			bodyBytes := cbor.RawMessage(parts[0])
			witnessBytes := cbor.RawMessage(parts[1])
			blockTxCbor := cbor.RawMessage(fullTxCbor)
			if limits.era == eraDijkstra {
				var normalizeErr error
				blockTxCbor, normalizeErr = dijkstraBlockTransactionParts(
					parts, partCount,
				)
				if normalizeErr != nil {
					b.logger.Debug(
						"failed to encode Dijkstra transaction block form, skipping",
						"component",
						"forging",
						"tx_hash",
						mempoolTx.Hash,
						"error",
						normalizeErr,
					)
					continue
				}
				// Cheap screen before the exact encode. Encoding the
				// candidate body re-encodes every transaction selected
				// so far, so it is O(selected) work per candidate; a
				// transaction whose own bytes already overflow the
				// remaining space cannot fit however it is encoded, and
				// pays neither that encode nor the re-validation below.
				if dijkstraBodySize+uint64(len(blockTxCbor)) >
					maxBlockSize {
					b.logger.Debug(
						"skipping transaction - does not fit the remaining block body",
						"component",
						"forging",
						"tx_hash",
						mempoolTx.Hash,
						"selected_body_size",
						dijkstraBodySize,
						"block_tx_size",
						len(blockTxCbor),
						"max_block_body_size",
						maxBlockSize,
					)
					continue
				}
			}
			// Re-validate the transaction against the current ledger
			// state. Between mempool admission and block assembly,
			// UTxOs may have been consumed, protocol parameters may
			// have changed, or other state mutations may have
			// invalidated the transaction. validate is pinned to one
			// ledger snapshot for the whole loop (see
			// withTxValidationSession above/below), so every
			// transaction in this candidate is checked against the
			// same UTxO set and protocol parameters.
			if err := guardTxValidation(
				mempoolTx.Hash,
				b.onTxValidationPanic,
				func() error {
					return validate(
						fullTx,
						consumedInputs,
						createdOutputs,
						pendingAccounts,
					)
				},
			); err != nil {
				b.logger.Debug(
					"skipping transaction - failed re-validation",
					"component", "forging",
					"tx_hash", mempoolTx.Hash,
					"error", err,
				)
				continue
			}

			// Check for intra-block double-spends using the consensus spent
			// set. A phase-2-invalid transaction consumes collateral, not
			// its regular inputs.
			consumed := fullTx.Consumed()
			txInputKeys = txInputKeys[:0]
			doubleSpend := false
			for _, input := range consumed {
				key := utxoref.ForInput(input)
				if _, exists := consumedInputs[key]; exists {
					b.logger.Debug(
						"skipping transaction - double-spend within block",
						"component", "forging",
						"tx_hash", mempoolTx.Hash,
						"conflicting_input", key,
					)
					doubleSpend = true
					break
				}
				txInputKeys = append(txInputKeys, key)
			}
			if doubleSpend {
				continue
			}

			// Pull ExUnits from every transaction-level witness set.
			estimatedTxExUnits, exUnitsErr := eras.DeclaredExUnits(fullTx)
			if exUnitsErr != nil {
				b.logger.Debug(
					"skipping transaction - invalid ExUnits",
					"component", "forging",
					"error", exUnitsErr,
				)
				continue
			}

			// Check MaxExUnits limit - skip this tx but continue trying
			// smaller ones, matching the MaxTxSize behavior above.
			// Use SafeAddExUnits to avoid overflow in the comparison.
			candidateExUnits, addErr := eras.SafeAddExUnits(
				totalExUnits,
				estimatedTxExUnits,
			)
			if addErr != nil ||
				candidateExUnits.Memory > maxExUnits.Memory ||
				candidateExUnits.Steps > maxExUnits.Steps {
				b.logger.Debug(
					"tx exceeds remaining ex units budget, skipping",
					"component", "forging",
					"current_memory", totalExUnits.Memory,
					"current_steps", totalExUnits.Steps,
					"tx_memory", estimatedTxExUnits.Memory,
					"tx_steps", estimatedTxExUnits.Steps,
					"max_memory", maxExUnits.Memory,
					"max_steps", maxExUnits.Steps,
				)
				continue
			}

			// Check the block's reference-script limit - skip this tx
			// but continue trying others, matching the ExUnits behavior
			// above.
			candidateRefScripts := totalRefScripts +
				mempoolTx.ReferenceScriptsBytes
			if boundRefScripts &&
				(candidateRefScripts < totalRefScripts ||
					candidateRefScripts > limits.maxRefScriptSize) {
				b.logger.Debug(
					"tx exceeds remaining reference script budget, skipping",
					"component", "forging",
					"tx_hash", mempoolTx.Hash,
					"current_ref_script_bytes", totalRefScripts,
					"tx_ref_script_bytes", mempoolTx.ReferenceScriptsBytes,
					"max_ref_script_bytes", limits.maxRefScriptSize,
				)
				continue
			}

			var metadataCbor cbor.RawMessage
			if aux := fullTx.AuxiliaryData(); aux != nil {
				ac := aux.Cbor()
				if len(ac) > 0 &&
					(len(ac) != 1 || (ac[0] != 0xF6 && ac[0] != 0xF5 && ac[0] != 0xF4)) {
					metadataCbor = ac
				}
			}
			if metadataCbor == nil && fullTx.Metadata() != nil {
				var err error
				metadataCbor, err = cbor.Encode(fullTx.Metadata())
				if err != nil {
					b.logger.Debug(
						"failed to encode transaction metadata",
						"component", "forging",
						"error", err,
					)
					continue
				}
			}

			if limits.era == eraDijkstra {
				// Exact block-body size, checked once the candidate is
				// known to be one the block could actually carry. Only a
				// re-validated transaction may end the pass: a candidate
				// that failed re-validation was never going into this
				// block, so letting it stop selection would shorten the
				// block for a reason unrelated to fullness -- on a
				// mempool re-validating badly, that is most of it.
				candidateBodySize := dijkstraBodySizeWithTransaction(
					dijkstraBodySize,
					len(transactions),
					blockTxCbor,
				)
				if candidateBodySize > maxBlockSize {
					b.logger.Debug(
						"block body size limit reached",
						"component", "forging",
						"candidate_body_size", candidateBodySize,
						"tx_size", txSize,
						"max_block_body_size", maxBlockSize,
					)
					break
				}
				dijkstraBodySize = candidateBodySize
			}
			if limits.era != eraDijkstra {
				candidateSize := encodedBodySize.withTransaction(
					bodyBytes, witnessBytes, metadataCbor, fullTx.IsValid(),
				)
				if candidateSize.size(limits.era) > maxBlockSize {
					b.logger.Debug(
						"block body size limit reached",
						"component", "forging",
						"candidate_body_size", candidateSize.size(limits.era),
						"max_block_body_size", maxBlockSize,
					)
					break
				}
				encodedBodySize = candidateSize
				if limits.era.hasInvalidTxs() && !fullTx.IsValid() {
					invalidTransactions = append(invalidTransactions, uint(len(transactions)))
				}
				transactionBodies = append(transactionBodies, bodyBytes)
				transactionWitnessSets = append(
					transactionWitnessSets,
					witnessBytes,
				)
				if metadataCbor != nil {
					transactionMetadataSet[uint(len(transactions))] = metadataCbor
				}
			}
			transactions = append(transactions, blockTxCbor)
			blockSize += txSize
			if len(transactions) == 1 {
				// The first admitted transaction gives a body-size-based hint
				// without reserving maps for a block that selects none. Cap the
				// hint because later transactions may be larger or fail validation.
				overlayHint := int(max(1, min(
					uint64(len(mempoolTxs)),
					maxBlockSize/max(txSize, 1),
					1024,
				)))
				consumedInputs = make(map[utxoref.Key]struct{}, overlayHint)
				createdOutputs = make(map[utxoref.Key]lcommon.Utxo, overlayHint)
			}
			// Safe to assign: overflow was already checked
			// via SafeAddExUnits when computing
			// candidateExUnits above.
			totalExUnits = candidateExUnits
			totalRefScripts = candidateRefScripts

			// Record consumed inputs so later transactions in this
			// block cannot spend the same UTxOs.
			for _, key := range txInputKeys {
				consumedInputs[key] = struct{}{}
			}
			// Record created outputs so later transactions in this block
			// can spend intra-block outputs without hitting the DB.
			for _, utxo := range fullTx.Produced() {
				createdOutputs[utxoref.ForUtxo(utxo)] = utxo
			}
			pendingAccounts.Apply(fullTx)

			b.logger.Debug(
				"added transaction to block candidate lists",
				"component", "forging",
				"tx_size", txSize,
				"block_size", blockSize,
				"tx_count", len(transactions),
				"total_memory", totalExUnits.Memory,
				"total_steps", totalExUnits.Steps,
			)
		}
		// However the pass ended -- mempool exhausted, block full, or
		// slot deadline -- a publication may have landed while the last
		// candidate was being re-validated, after the per-candidate
		// check had already run. Returning the block would ship a
		// selection from a superseded snapshot and bypass the forge
		// loop's in-slot retry.
		if err := ctx.Err(); err != nil {
			return err
		}
		if !stillCurrent() {
			return errTxValidationSnapshotChanged
		}
		return nil
	}

	var selectErr error
	switch {
	case len(mempoolTxs) == 0:
		// Nothing to select, so there is no snapshot to pin and no
		// pinned generation for a concurrent ledger publication to
		// invalidate. Opening a session here would let an unrelated
		// publication reject a candidate that contains no transaction
		// validated against anything -- which cost whole leader slots
		// on the empty-body fallback path and on genuinely idle
		// producers.
	case constraints.emptyBody:
		// The prepared prefix is not re-validated: running ledger
		// validation here is the work the slot budget no longer allows.
		// Size, ExUnits and double-spend screens still apply.
		selectErr = selectTransactions(
			func(
				_ ledger.Transaction,
				_ map[utxoref.Key]struct{},
				_ map[utxoref.Key]lcommon.Utxo,
				_ *utxoref.StateOverlay,
			) error {
				return nil
			},
			func() bool { return true },
		)
	case b.txValidator != nil:
		endView := beginForgePhase(ctx, "block.forge.ledger_view_session")
		selectErr = withTxValidationSessionAtSlot(
			ctx,
			b.txValidator,
			slot,
			selectTransactions,
		)
		if tracing.Enabled() {
			endView(attribute.Bool("forge.phase.failed", selectErr != nil))
		}
	default:
		// No validator configured: skip ledger re-validation entirely
		// (unchanged from before), but still run the same selection loop
		// and stillCurrent trivially holds since there is no session to
		// go stale.
		selectErr = selectTransactions(
			func(
				_ ledger.Transaction,
				_ map[utxoref.Key]struct{},
				_ map[utxoref.Key]lcommon.Utxo,
				_ *utxoref.StateOverlay,
			) error {
				return nil
			},
			func() bool { return true },
		)
	}
	if selectErr != nil {
		return nil, nil, fmt.Errorf(
			"failed to select block transactions: %w",
			selectErr,
		)
	}
	if leios.Announcement != nil && leios.rankingTransactions != nil &&
		!preparedRankingPrefixMatches(
			transactions,
			leios.rankingTransactions,
		) {
		// The announced endorser block was selected after applying the
		// complete prepared ranking prefix. A deadline or a changed limit may
		// shorten that prefix during the final build; in that case the header
		// must not announce an endorser block whose prerequisite state it does
		// not carry.
		b.logger.Warn(
			"dropping Leios announcement because its ranking prefix was not retained",
			"component", "forging",
			"selected_tx_count", len(transactions),
			"prepared_tx_count", len(leios.rankingTransactions),
		)
		leios.Announcement = nil
	}
	if err := b.checkAppliedTipRelation(
		currentTip,
		parentPoint,
		blockCtx != nil,
	); err != nil {
		return nil, nil, err
	}

	// The chain tip captured above is what nextBlockNumber and prevHash were
	// resolved from -- directly on the live-tip path, and as the contested
	// block on the explicit-context path. If a concurrent block
	// advanced the chain while transactions were being selected above,
	// binding to that stale parent would only be caught later, after VRF
	// and KES signing, when chain adoption re-checks the parent and
	// rejects the block. Recheck now so a stale parent is rejected before
	// that wasted work, with a diagnostic naming what changed.
	if reTip := b.chainTip.Tip(); !tipsEqual(reTip, currentTip) {
		return nil, nil, fmt.Errorf(
			"%w: parent tip changed from %x/%d to %x/%d during transaction selection",
			errParentChangedDuringBuild,
			currentTip.Point.Hash,
			currentTip.BlockNumber,
			reTip.Point.Hash,
			reTip.BlockNumber,
		)
	}

	endAssembly := beginForgePhase(ctx, "block.forge.assemble")
	defer endAssembly()
	var metadataSet lcommon.TransactionMetadataSet
	if limits.era != eraDijkstra {
		metadataCbor, err := cbor.Encode(transactionMetadataSet)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to encode transaction metadata set: %w",
				err,
			)
		}
		if err := metadataSet.UnmarshalCBOR(metadataCbor); err != nil {
			return nil, nil, fmt.Errorf(
				"failed to unmarshal transaction metadata set: %w",
				err,
			)
		}
	}

	// Compute the era-specific block body hash. Shelley through Conway hash
	// body components; Dijkstra hashes the encoded block_body CBOR directly.
	bodyHash, actualBlockBodySize, err := computeBlockBodyHash(
		limits.era,
		transactions,
		transactionBodies,
		transactionWitnessSets,
		metadataSet,
		invalidTransactions,
		leiosCert,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to compute block body hash: %w",
			err,
		)
	}
	if actualBlockBodySize > maxBlockSize {
		return nil, nil, fmt.Errorf(
			"block body size %d exceeds MaxBlockBodySize %d",
			actualBlockBodySize,
			maxBlockSize,
		)
	}

	// Get VRF key from credentials. A VRF-free header carries none.
	vrfVKey := credentials.vrfVKey()
	if b.vrfFree {
		if limits.era.isTPraos() {
			return nil, nil, errors.New(
				"a VRF-free header requires a Praos era",
			)
		}
		vrfVKey = []byte{}
	} else if len(vrfVKey) == 0 {
		return nil, nil, errors.New("VRF verification key not loaded")
	}
	postQuantum := credentials.pq.Active()
	if postQuantum {
		if limits.era.isTPraos() {
			return nil, nil, errors.New(
				"post-quantum cryptography requires a Praos era",
			)
		}
	} else if !b.vrfFree && len(vrfVKey) != 32 {
		return nil, nil, fmt.Errorf(
			"invalid VRF verification key size: got %d bytes, expected 32",
			len(vrfVKey),
		)
	}

	// Compute VRF proof(s) for leader election. Use the block slot's
	// epoch rather than the ledger's current epoch because the slot
	// clock can reach a new epoch before block processing commits the
	// epoch rollover.
	//
	// Praos eras (Babbage/Conway) carry a single combined VRF result
	// in the header. TPraos eras (Shelley→Alonzo) carry two: one for
	// the epoch nonce contribution (NonceVrf, seed = SeedEta) and one
	// for leader eligibility (LeaderVrf, seed = SeedL). Both TPraos
	// proofs use the same VRF key but different inputs constructed via
	// vrf.MkSeedTPraos.
	blockEpoch, err := b.epochNonce.EpochForSlot(slot)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to resolve epoch for slot %d: %w",
			slot,
			err,
		)
	}
	epochNonce := b.epochNonce.EpochNonce(ctx, blockEpoch)
	if len(epochNonce) == 0 {
		return nil, nil, errors.New("epoch nonce not available")
	}

	// Validate slot fits in int64 before conversion for VRF input
	if slot > math.MaxInt64 {
		return nil, nil, fmt.Errorf("slot %d exceeds int64 max", slot)
	}

	var (
		praosVrf            lcommon.VrfResult
		nonceVrf, leaderVrf lcommon.VrfResult
	)
	if limits.era.isTPraos() {
		nonceInput, err := eras.VRFSeedTPraos(
			slot,
			epochNonce,
			vrf.SeedEta(),
		)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to create TPraos nonce VRF input: %w",
				err,
			)
		}
		nonceProof, nonceOutput, err := credentials.vrfProve(nonceInput)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to generate TPraos nonce VRF proof: %w",
				err,
			)
		}
		leaderInput, err := eras.VRFSeedTPraos(
			slot,
			epochNonce,
			vrf.SeedL(),
		)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to create TPraos leader VRF input: %w",
				err,
			)
		}
		leaderProof, leaderOutput, err := credentials.vrfProve(leaderInput)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to generate TPraos leader VRF proof: %w",
				err,
			)
		}
		nonceVrf = lcommon.VrfResult{Output: nonceOutput, Proof: nonceProof}
		leaderVrf = lcommon.VrfResult{Output: leaderOutput, Proof: leaderProof}
	} else if b.vrfFree {
		praosVrf = lcommon.VrfResult{Output: []byte{}, Proof: []byte{}}
	} else {
		alpha, err := eras.VRFInputPraos(slot, epochNonce)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create VRF input: %w", err)
		}
		vrfProof, vrfOutput, err := credentials.vrfProveForSlot(
			slot, alpha, b.logger,
		)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to generate VRF proof: %w", err)
		}
		praosVrf = lcommon.VrfResult{Output: vrfOutput, Proof: vrfProof}
	}

	// Get OpCert from credentials
	opCert := credentials.opCert()
	if opCert == nil {
		return nil, nil, errors.New("operational certificate not loaded")
	}
	// Get issuer vkey (cold vkey) from operational certificate.
	// The IssuerVkey identifies the pool operator via their cold key.
	issuerVKey := opCert.ColdVKey
	if postQuantum {
		if !pqcrypto.IsSignaturePublicKeyObject(issuerVKey) {
			return nil, nil, errors.New(
				"cold verification key is not a post-quantum object",
			)
		}
	} else if len(issuerVKey) != 32 {
		return nil, nil, fmt.Errorf(
			"invalid cold verification key size: expected 32, got %d",
			len(issuerVKey),
		)
	}
	issuerVKeyArray := bytes.Clone(issuerVKey)
	issuerWire := issuerVKeyArray
	opCertWire := praosOpCert{
		HotVkey:        opCert.KESVKey,
		SequenceNumber: opCert.IssueNumber,
		KesPeriod:      opCert.KESPeriod,
		Signature:      opCert.Signature,
	}
	if postQuantum && credentials.pq.OpCertReuseActive() {
		var poolHash lcommon.PoolKeyHash
		issuerWire, opCertWire, poolHash = opCertReuseWire(opCert)
		if !b.opCertIntroduced(ctx, parentPoint.Hash, isGenesis, poolHash, opCert) {
			opCertWire.ColdVkey = issuerVKeyArray
			opCertWire.Signature = opCert.Signature
		}
	}

	// Build header body with nullable PrevHash so the first block
	// after genesis encodes prevHash as CBOR null (required by the
	// Cardano protocol).
	var prevHash *lcommon.Blake2b256
	if !isGenesis {
		if len(parentPoint.Hash) != 32 {
			return nil, nil, fmt.Errorf(
				"invalid parent hash length: expected 32 (Blake2b-256), got %d",
				len(parentPoint.Hash),
			)
		}
		h := lcommon.NewBlake2b256(parentPoint.Hash)
		prevHash = &h
	}

	// The header body shape differs between Praos and TPraos eras:
	// Praos packs OpCert/ProtoVersion as nested structs and carries a
	// single combined VrfResult; TPraos uses flat OpCert/proto fields
	// and carries separate NonceVrf and LeaderVrf results. KESSign
	// signs whichever encoded body shape we hand it.
	var headerBody any
	if limits.era.isTPraos() {
		headerBody = tpraosHeaderBody{
			BlockNumber:          nextBlockNumber,
			Slot:                 slot,
			PrevHash:             prevHash,
			IssuerVkey:           lcommon.IssuerVkey(issuerVKeyArray),
			VrfKey:               vrfVKey,
			NonceVrf:             nonceVrf,
			LeaderVrf:            leaderVrf,
			BlockBodySize:        actualBlockBodySize,
			BlockBodyHash:        bodyHash,
			OpCertHotVkey:        opCert.KESVKey,
			OpCertSequenceNumber: opCert.IssueNumber,
			OpCertKesPeriod:      opCert.KESPeriod,
			OpCertSignature:      opCert.Signature,
			ProtoMajorVersion:    limits.protoMajor,
			ProtoMinorVersion:    b.protocolMinor,
		}
	} else if limits.era == eraDijkstra &&
		(!b.dijkstraLegacyPraosHeader || b.leiosHeaderExtension || !leios.empty() || leiosCert != nil) {
		leiosAnnouncement, err := dijkstraLeiosAnnouncementForHeader(leios)
		if err != nil {
			return nil, nil, err
		}
		headerBody = dijkstraLeiosHeaderBody{
			BlockNumber:   nextBlockNumber,
			Slot:          slot,
			PrevHash:      prevHash,
			IssuerVkey:    issuerWire,
			VrfKey:        vrfVKey,
			VrfResult:     praosVrf,
			BlockBodySize: actualBlockBodySize,
			BlockBodyHash: bodyHash,
			OpCert:        opCertWire,
			ProtoVersion: babbage.BabbageProtoVersion{
				Major: limits.protoMajor,
				Minor: b.protocolMinor,
			},
			LeiosCertified:    leiosCert != nil,
			LeiosAnnouncement: leiosAnnouncement,
		}
	} else {
		headerBody = nullablePrevHashHeaderBody{
			BlockNumber:   nextBlockNumber,
			Slot:          slot,
			PrevHash:      prevHash,
			IssuerVkey:    issuerWire,
			VrfKey:        vrfVKey,
			VrfResult:     praosVrf,
			BlockBodySize: actualBlockBodySize,
			BlockBodyHash: bodyHash,
			OpCert:        opCertWire,
			ProtoVersion: babbage.BabbageProtoVersion{
				Major: limits.protoMajor,
				Minor: b.protocolMinor,
			},
		}
	}

	// Sign the block header with KES. A production Chain binds this callback
	// to its mutex, so the parent cannot change between the final comparison
	// and the signature. The fallback preserves compatibility with external
	// providers that only expose Tip; their final read remains advisory and
	// AddBlock is still the authoritative admission check.
	var headerCbor []byte
	endAssembly()
	endSign := beginForgePhase(ctx, "block.forge.sign")
	defer endSign()
	encodeAndSign := func(reTip ochainsync.Tip) error {
		if !tipsEqual(reTip, currentTip) {
			return fmt.Errorf(
				"%w: parent tip changed from %x/%d to %x/%d before signing",
				errParentChangedDuringBuild,
				currentTip.Point.Hash,
				currentTip.BlockNumber,
				reTip.Point.Hash,
				reTip.BlockNumber,
			)
		}
		// First, serialize the header body for signing.
		headerBodyCbor, err := cbor.Encode(headerBody)
		if err != nil {
			return fmt.Errorf("failed to encode header body: %w", err)
		}

		signature, err := credentials.kesSign(kesPeriod, headerBodyCbor)
		if err != nil {
			return fmt.Errorf("failed to sign block header: %w", err)
		}
		if attempt := forgeAttemptFrom(ctx); attempt != nil {
			attempt.signedAt = time.Now()
		}

		// Build the block CBOR using the pre-encoded header body to
		// ensure the prevHash encoding (null vs bytes) matches what was
		// signed. Re-encoding via the gouroboros struct types would
		// lose the null encoding for genesis blocks.
		headerCbor, err = cbor.Encode(rawBlockHeader{
			Body:      cbor.RawMessage(headerBodyCbor),
			Signature: signature,
		})
		if err != nil {
			return fmt.Errorf("failed to encode block header: %w", err)
		}
		return nil
	}
	if provider, ok := b.chainTip.(ChainTipHeaderSigningProvider); ok {
		err = provider.WithTipAndHeader(
			func(reTip, headerTip ochainsync.Tip) error {
				if !tipsEqual(headerTip, reTip) &&
					!headerFrontierInFlight(reTip, headerTip, slot) {
					return fmt.Errorf(
						"%w: admitted header frontier moved ahead of parent before signing",
						errParentChangedDuringBuild,
					)
				}
				return encodeAndSign(reTip)
			},
		)
	} else if provider, ok := b.chainTip.(ChainTipSigningProvider); ok {
		err = provider.WithTip(encodeAndSign)
	} else {
		err = encodeAndSign(b.chainTip.Tip())
	}
	if tracing.Enabled() {
		endSign(attribute.Bool("forge.phase.failed", err != nil))
	}
	if err != nil {
		return nil, nil, err
	}
	signed := recordSignedHeader(
		ctx,
		headerCbor,
		parentPoint.Hash,
		slot,
		nextBlockNumber,
		actualBlockBodySize,
	)
	if signed != nil {
		at := forgeAttemptFrom(ctx).signedAt
		defer signed.End(trace.WithTimestamp(at))
	}
	blockCbor, err := encodeBlockCbor(
		limits.era,
		cbor.RawMessage(headerCbor),
		transactions,
		transactionBodies,
		transactionWitnessSets,
		metadataSet,
		invalidTransactions,
		leiosCert,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to marshal forged block to CBOR: %w",
			err,
		)
	}
	if signed != nil {
		signed.SetAttributes(attribute.Int("block.size", len(blockCbor)))
	}

	// Re-decode block from CBOR via the era-correct constructor.
	// Hash() and other accessors expect the original CBOR to be
	// stored on the typed block, so we round-trip through the
	// matching era's block decoder.
	ledgerBlock, err := decodeBlockFromCbor(limits.era, blockCbor)
	if err != nil {
		// The forged block failed to round-trip through its own era
		// decoder, so this winning slot would be silently dropped. Dump
		// the generated block in Cardano-aware CBOR diagnostic notation
		// so the encoder/decoder wire-shape mismatch is diagnosable from
		// the logs rather than only via the opaque unmarshal error.
		b.logger.Error(
			"forged block failed to re-decode; dumping CBOR diagnostics",
			"component", "forging",
			"era", limits.era,
			"proto_major", limits.protoMajor,
			"tx_count", len(transactions),
			"block_cbor_len", len(blockCbor),
			"error", err,
			"diagnostics", forgedBlockDiagnostics(blockCbor),
		)
		return nil, nil, fmt.Errorf(
			"failed to unmarshal forged block from generated CBOR: %w",
			err,
		)
	}

	b.logger.Debug(
		"successfully built block",
		"component", "forging",
		"era_major", limits.protoMajor,
		"slot", ledgerBlock.SlotNumber(),
		"hash", ledgerBlock.Hash(),
		"block_number", ledgerBlock.BlockNumber(),
		"prev_hash", ledgerBlock.PrevHash(),
		"block_size", blockSize,
		"tx_count", len(transactions),
		"total_memory", totalExUnits.Memory,
		"total_steps", totalExUnits.Steps,
	)
	if err := credentials.ensureCurrent(); err != nil {
		return nil, nil, fmt.Errorf(
			"credentials changed during block assembly: %w",
			err,
		)
	}

	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return ledgerBlock, blockCbor, nil
}

func (b *DefaultBlockBuilder) checkAppliedTipRelation(
	currentTip ochainsync.Tip,
	parentPoint ocommon.Point,
	allowAlternativeParent bool,
) error {
	appliedProvider, hasAppliedTip := b.txValidator.(AppliedTipProvider)
	relationProvider, hasRelation := b.chainTip.(ChainTipRelationProvider)
	if !hasAppliedTip && !hasRelation {
		return nil
	}
	if !hasAppliedTip || !hasRelation {
		return errors.New("forge parent ancestry providers are incomplete")
	}
	appliedTip, _ := appliedProvider.ForgeTipSnapshot()
	tip, depth, ancestor, err := relationProvider.TipRelation(
		appliedTip.Point,
	)
	if err != nil {
		return fmt.Errorf("check forge parent ancestry: %w", err)
	}
	if !tipsEqual(tip, currentTip) {
		return fmt.Errorf(
			"%w: parent changed while checking ledger ancestry",
			errParentChangedDuringBuild,
		)
	}
	if !ancestor || depth > forgeMaxUnappliedBlocks {
		return fmt.Errorf(
			"forge parent exceeds the maximum unapplied block depth: ancestor=%t depth=%d max=%d",
			ancestor,
			depth,
			forgeMaxUnappliedBlocks,
		)
	}
	if pointsEqual(parentPoint, currentTip.Point) {
		return nil
	}
	if allowAlternativeParent {
		parentTip, parentDepth, parentAncestor, err := relationProvider.TipRelation(
			parentPoint,
		)
		if err != nil {
			return fmt.Errorf(
				"check alternative forge parent ancestry: %w",
				err,
			)
		}
		if !tipsEqual(parentTip, currentTip) || !parentAncestor ||
			parentDepth != 1 {
			return errors.New(
				"alternative forge parent is not the direct chain-tip predecessor",
			)
		}
		if !pointsEqual(appliedTip.Point, parentPoint) &&
			!tipsEqual(appliedTip, currentTip) {
			return fmt.Errorf(
				"%w: ledger tip is neither the alternative's parent nor its rival",
				errParentChangedDuringBuild,
			)
		}
		return nil
	}
	if !pointsEqual(parentPoint, appliedTip.Point) {
		return errors.New(
			"alternative forge parent does not match the applied ledger tip",
		)
	}
	return nil
}

// hashRawCBORArray hashes the same definite-length array that cbor.Encode
// writes for []cbor.RawMessage without materializing the complete array.
func hashRawCBORArray(items []cbor.RawMessage) ([32]byte, uint64, error) {
	h, err := blake2b.New256(nil)
	if err != nil {
		return [32]byte{}, 0, err
	}
	size := writeRawCBORArray(h, items)
	var sum [32]byte
	h.Sum(sum[:0])
	return sum, size, nil
}

func writeRawCBORArray(h hash.Hash, items []cbor.RawMessage) uint64 {
	var header [9]byte
	var headerLen int
	switch n := uint64(len(items)); {
	case n < 24:
		header[0], headerLen = 0x80|byte(n), 1
	case n <= math.MaxUint8:
		header[0], header[1], headerLen = 0x98, byte(n), 2
	case n <= math.MaxUint16:
		header[0], headerLen = 0x99, 3
		binary.BigEndian.PutUint16(header[1:], uint16(n))
	case n <= math.MaxUint32:
		header[0], headerLen = 0x9a, 5
		binary.BigEndian.PutUint32(header[1:], uint32(n))
	default:
		header[0], headerLen = 0x9b, 9
		binary.BigEndian.PutUint64(header[1:], n)
	}
	_, _ = h.Write(header[:headerLen])
	size := uint64(headerLen)
	for _, item := range items {
		// RawMessage.MarshalCBOR encodes an empty value as CBOR null.
		if len(item) == 0 {
			_, _ = h.Write([]byte{0xf6})
			size++
			continue
		}
		_, _ = h.Write(item)
		size += uint64(len(item))
	}
	return size
}

// computeBlockBodyHash computes the block body hash as per Cardano spec.
// Pre-Alonzo hashes three CBOR-encoded components; Alonzo through Conway add
// the invalid-transactions component. Dijkstra hashes the encoded block_body
// CBOR directly. The size is the sum of component sizes, or the Dijkstra body
// size. txBodies and witnessSets hold raw, era-specific transaction CBOR.
func computeBlockBodyHash(
	era eraKind,
	transactions []cbor.RawMessage,
	txBodies []cbor.RawMessage,
	witnessSets []cbor.RawMessage,
	metadataSet lcommon.TransactionMetadataSet,
	invalidTxs []uint,
	leiosCert *dijkstra.DijkstraLeiosCertificate,
) (lcommon.Blake2b256, uint64, error) {
	if era == eraDijkstra {
		body, err := rawDijkstraBlockBodyForEncoding(
			transactions,
			leiosCert,
		)
		if err != nil {
			return lcommon.Blake2b256{}, 0, err
		}
		h, err := blake2b.New256(nil)
		if err != nil {
			return lcommon.Blake2b256{}, 0, err
		}
		_, _ = h.Write([]byte{0x83}) // [transactions, leios, peras]
		size := 1 + writeRawCBORArray(h, body.Transactions)
		_, _ = h.Write(body.LeiosCertificate)
		size += uint64(len(body.LeiosCertificate))
		_, _ = h.Write(body.PerasCertificate)
		size += uint64(len(body.PerasCertificate))
		var sum [32]byte
		h.Sum(sum[:0])
		return lcommon.NewBlake2b256(sum[:]), size, nil
	}

	// Normalize nil slices to empty so CBOR encodes as 0x80 (empty
	// array) rather than 0xf6 (null). This must match the encoding
	// in the era's Block.MarshalCBOR, which applies the same
	// normalization before serializing the block.
	if txBodies == nil {
		txBodies = []cbor.RawMessage{}
	}
	if witnessSets == nil {
		witnessSets = []cbor.RawMessage{}
	}
	if invalidTxs == nil {
		invalidTxs = []uint{}
	}

	var bodyHashes []byte
	var totalSize uint64

	// Hash transaction bodies
	txBodiesHash, txBodiesSize, err := hashRawCBORArray(txBodies)
	if err != nil {
		return lcommon.Blake2b256{}, 0, fmt.Errorf(
			"failed to hash transaction bodies: %w", err,
		)
	}
	bodyHashes = append(bodyHashes, txBodiesHash[:]...)
	totalSize += txBodiesSize

	// Hash witness sets
	witnessesHash, witnessesSize, err := hashRawCBORArray(witnessSets)
	if err != nil {
		return lcommon.Blake2b256{}, 0, fmt.Errorf(
			"failed to hash witness sets: %w", err,
		)
	}
	bodyHashes = append(bodyHashes, witnessesHash[:]...)
	totalSize += witnessesSize

	// Hash metadata set
	metadataCbor := metadataSet.Cbor()
	if len(metadataCbor) == 0 {
		var err error
		metadataCbor, err = cbor.Encode(metadataSet)
		if err != nil {
			return lcommon.Blake2b256{}, 0, fmt.Errorf(
				"failed to encode metadata set: %w",
				err,
			)
		}
	}
	metadataHash := blake2b.Sum256(metadataCbor)
	bodyHashes = append(bodyHashes, metadataHash[:]...)
	totalSize += uint64(len(metadataCbor))

	if era.hasInvalidTxs() {
		// gouroboros's body-hash validator (common.ValidateBlockBodyHash)
		// hashes the raw CBOR bytes of each block field as they appear
		// on the wire — including framing — so the invalid_transactions
		// hash component must be encoded the same way encodeBlockCbor
		// emits the field. Alonzo uses indefinite-length framing for
		// this list; Babbage and Conway use definite-length.
		var invalidCbor []byte
		var err error
		if era.usesIndefInvalidList() {
			indef := make(cbor.IndefLengthList, 0, len(invalidTxs))
			for _, v := range invalidTxs {
				indef = append(indef, v)
			}
			invalidCbor, err = cbor.Encode(indef)
		} else {
			invalidCbor, err = cbor.Encode(invalidTxs)
		}
		if err != nil {
			return lcommon.Blake2b256{}, 0, fmt.Errorf(
				"failed to encode invalid transactions: %w",
				err,
			)
		}
		invalidHash := blake2b.Sum256(invalidCbor)
		bodyHashes = append(bodyHashes, invalidHash[:]...)
		totalSize += uint64(len(invalidCbor))
	}

	// Final hash of concatenated hashes
	finalHash := blake2b.Sum256(bodyHashes)
	return lcommon.NewBlake2b256(finalHash[:]), totalSize, nil
}

// ComputeConwayBlockBodyHash computes the block body hash for a Conway-era
// block per the Cardano spec (see computeBlockBodyHash), given the typed
// transaction bodies/witness sets that will be placed into the block. Each
// element is CBOR-encoded individually before hashing, matching the byte
// form the Conway block's own MarshalCBOR produces for that same element.
//
// Exported for the dev-mode forging path (ledger/state.go), which builds
// blocks directly from typed mempool transactions rather than through
// Builder.
func ComputeConwayBlockBodyHash(
	txBodies []conway.ConwayTransactionBody,
	witnessSets []conway.ConwayTransactionWitnessSet,
	metadataSet lcommon.TransactionMetadataSet,
) (lcommon.Blake2b256, uint64, error) {
	txBodiesCbor := make([]cbor.RawMessage, len(txBodies))
	for i, body := range txBodies {
		encoded, err := cbor.Encode(body)
		if err != nil {
			return lcommon.Blake2b256{}, 0, fmt.Errorf(
				"failed to encode transaction body %d: %w",
				i,
				err,
			)
		}
		txBodiesCbor[i] = encoded
	}
	witnessSetsCbor := make([]cbor.RawMessage, len(witnessSets))
	for i, ws := range witnessSets {
		encoded, err := cbor.Encode(ws)
		if err != nil {
			return lcommon.Blake2b256{}, 0, fmt.Errorf(
				"failed to encode witness set %d: %w",
				i,
				err,
			)
		}
		witnessSetsCbor[i] = encoded
	}
	return computeBlockBodyHash(
		eraConway,
		nil,
		txBodiesCbor,
		witnessSetsCbor,
		metadataSet,
		[]uint{},
		nil,
	)
}

// praosOpCert is the operational_cert array a Praos-era header body carries:
// hot_vkey, sequence_number, kes_period, sigma. It is declared here rather
// than reused from gouroboros for the same reason the header bodies around it
// are -- these structs are what dingo KES-signs, so their field widths are
// dingo's to fix. The counter and KES period are uint64 because that is what
// cardano-ledger decodes (Word64 and KESPeriod{Word}) and what the CDDL
// declares (uint .size 8); a narrower field would truncate a counter the
// chain accepts. Encoded CBOR is identical for any value either width can
// hold, so this changes no wire bytes.
type praosOpCert struct {
	cbor.StructAsArray
	HotVkey        []byte
	SequenceNumber uint64
	KesPeriod      uint64
	Signature      []byte
	// Compact selects the operational certificate reuse form, whose fourth
	// element is auth = [? [issuer_vkey, sigma]]: ColdVkey and Signature
	// when the header introduces the certificate, both nil when it reuses
	// one.
	Compact  bool
	ColdVkey []byte
}

type praosOpCertClassic struct {
	cbor.StructAsArray
	HotVkey        []byte
	SequenceNumber uint64
	KesPeriod      uint64
	Signature      []byte
}

func (o praosOpCert) MarshalCBOR() ([]byte, error) {
	if !o.Compact {
		return cbor.Encode(&praosOpCertClassic{
			HotVkey:        o.HotVkey,
			SequenceNumber: o.SequenceNumber,
			KesPeriod:      o.KesPeriod,
			Signature:      o.Signature,
		})
	}
	auth := []any{}
	if o.ColdVkey != nil {
		auth = append(auth, []any{o.ColdVkey, o.Signature})
	}
	return cbor.Encode([]any{
		o.HotVkey, o.SequenceNumber, o.KesPeriod, auth,
	})
}

// opCertReuseWire returns the issuer field and the operational certificate of
// a header under operational certificate reuse: the pool key hash in place of
// the key, and an empty auth. The caller fills the auth in when the header
// must introduce the certificate.
func opCertReuseWire(
	opCert *OpCert,
) ([]byte, praosOpCert, lcommon.PoolKeyHash) {
	pool := lcommon.PoolKeyHash(lcommon.Blake2b224Hash(opCert.ColdVKey))
	return bytes.Clone(pool.Bytes()), praosOpCert{
		HotVkey:        opCert.KESVKey,
		SequenceNumber: opCert.IssueNumber,
		KesPeriod:      opCert.KESPeriod,
		Compact:        true,
	}, pool
}

// opCertIntroduced reports whether the chain the block extends already holds
// an introduction of opCert, so the header may omit its auth. Anything short
// of a positive answer, including the first block of a chain, a failed
// lookup and a missing checker, reports false: a header with auth is valid
// whatever the chain holds.
func (b *DefaultBlockBuilder) opCertIntroduced(
	ctx context.Context,
	parentHash []byte,
	isGenesis bool,
	pool lcommon.PoolKeyHash,
	opCert *OpCert,
) bool {
	if b.opCertChain == nil || isGenesis {
		return false
	}
	introduced, err := b.opCertChain.OpCertIntroducedOnChain(
		ctx,
		parentHash,
		pool,
		opCert.KESVKey,
		opCert.IssueNumber,
		opCert.KESPeriod,
	)
	if err != nil {
		b.logger.Debug(
			"operational certificate introduction lookup failed; including auth",
			"error", err,
		)
		return false
	}
	return introduced
}

// nullablePrevHashHeaderBody mirrors BabbageBlockHeaderBody but uses a
// pointer for PrevHash so nil encodes as CBOR null (genesis origin).
// Used for Babbage and Conway (Praos) header bodies.
type nullablePrevHashHeaderBody struct {
	cbor.StructAsArray
	BlockNumber   uint64
	Slot          uint64
	PrevHash      *lcommon.Blake2b256
	IssuerVkey    []byte
	VrfKey        []byte
	VrfResult     lcommon.VrfResult
	BlockBodySize uint64
	BlockBodyHash lcommon.Blake2b256
	OpCert        praosOpCert
	ProtoVersion  babbage.BabbageProtoVersion
}

// dijkstraLeiosHeaderBody is the Musashi prototype's 12-field Praos header
// body: the standard Babbage shape plus leios_certified and leios_announcement.
type dijkstraLeiosHeaderBody struct {
	cbor.StructAsArray
	BlockNumber       uint64
	Slot              uint64
	PrevHash          *lcommon.Blake2b256
	IssuerVkey        []byte
	VrfKey            []byte
	VrfResult         lcommon.VrfResult
	BlockBodySize     uint64
	BlockBodyHash     lcommon.Blake2b256
	OpCert            praosOpCert
	ProtoVersion      babbage.BabbageProtoVersion
	LeiosCertified    bool
	LeiosAnnouncement cbor.RawMessage
}

// tpraosHeaderBody mirrors ShelleyBlockHeaderBody (used by Shelley,
// Allegra, Mary, and Alonzo via embedding) but uses a pointer for
// PrevHash so nil encodes as CBOR null at the Shelley boundary. The
// flat OpCert and protocol-version fields differ from the struct-shape
// equivalents in BabbageBlockHeaderBody — TPraos pre-dates the
// header-body refactor that introduced the nested structs.
type tpraosHeaderBody struct {
	cbor.StructAsArray
	BlockNumber          uint64
	Slot                 uint64
	PrevHash             *lcommon.Blake2b256
	IssuerVkey           lcommon.IssuerVkey
	VrfKey               []byte
	NonceVrf             lcommon.VrfResult
	LeaderVrf            lcommon.VrfResult
	BlockBodySize        uint64
	BlockBodyHash        lcommon.Blake2b256
	OpCertHotVkey        []byte
	OpCertSequenceNumber uint64
	OpCertKesPeriod      uint64
	OpCertSignature      []byte
	ProtoMajorVersion    uint64
	ProtoMinorVersion    uint64
}

// rawBlockHeader encodes a block header with a pre-encoded body. This
// preserves the exact CBOR bytes that were KES-signed.
type rawBlockHeader struct {
	cbor.StructAsArray
	Body      cbor.RawMessage
	Signature []byte
}

// rawShelleyEraBlock encodes a Shelley/Allegra/Mary block: 4 elements,
// no invalid_transactions list.
type rawShelleyEraBlock struct {
	cbor.StructAsArray
	Header                 cbor.RawMessage
	TransactionBodies      []cbor.RawMessage
	TransactionWitnessSets []cbor.RawMessage
	TransactionMetadataSet lcommon.TransactionMetadataSet
}

// rawAlonzoBlock encodes an Alonzo block: 5 elements, with an
// indefinite-length invalid_transactions list (matching the on-chain
// encoding gouroboros's AlonzoBlock.MarshalCBOR emits).
type rawAlonzoBlock struct {
	cbor.StructAsArray
	Header                 cbor.RawMessage
	TransactionBodies      []cbor.RawMessage
	TransactionWitnessSets []cbor.RawMessage
	TransactionMetadataSet lcommon.TransactionMetadataSet
	InvalidTransactions    cbor.IndefLengthList
}

// rawBabbageEraBlock encodes a Babbage/Conway block: 5 elements with a
// definite-length invalid_transactions list.
type rawBabbageEraBlock struct {
	cbor.StructAsArray
	Header                 cbor.RawMessage
	TransactionBodies      []cbor.RawMessage
	TransactionWitnessSets []cbor.RawMessage
	TransactionMetadataSet lcommon.TransactionMetadataSet
	InvalidTransactions    []uint
}

// rawDijkstraBlockBody encodes the current Dijkstra block_body:
// [[* transaction], leios_certificate / nil, peras_certificate / nil].
// CertRBs populate leios_certificate; peras remains CBOR null.
type rawDijkstraBlockBody struct {
	cbor.StructAsArray
	Transactions     []cbor.RawMessage
	LeiosCertificate cbor.RawMessage
	PerasCertificate cbor.RawMessage
}

// rawDijkstraBlock encodes a Dijkstra block as [header, block_body].
type rawDijkstraBlock struct {
	cbor.StructAsArray
	Header    cbor.RawMessage
	BlockBody rawDijkstraBlockBody
}

func dijkstraLeiosCertificateForBlock(
	cert *lcommon.LeiosEbCertificate,
) (*dijkstra.DijkstraLeiosCertificate, error) {
	if cert == nil {
		return nil, nil
	}
	ret := &dijkstra.DijkstraLeiosCertificate{
		Signers:             append([]byte(nil), cert.Signers...),
		AggregatedSignature: append([]byte(nil), cert.AggregatedSignature...),
	}
	raw, err := ret.MarshalCBOR()
	if err != nil {
		return nil, fmt.Errorf("encode Dijkstra Leios certificate: %w", err)
	}
	var decoded dijkstra.DijkstraLeiosCertificate
	if _, err := cbor.Decode(raw, &decoded); err != nil {
		return nil, fmt.Errorf("validate Dijkstra Leios certificate: %w", err)
	}
	return &decoded, nil
}

func preparedRankingPrefixMatches(
	selected []cbor.RawMessage,
	prepared []MempoolTransaction,
) bool {
	if len(selected) != len(prepared) {
		return false
	}
	for i := range prepared {
		expected, err := leiosBlockTransactionCbor(prepared[i].Cbor)
		if err != nil || !bytes.Equal(selected[i], expected) {
			return false
		}
	}
	return true
}

func dijkstraLeiosAnnouncementForHeader(
	leios LeiosBlockData,
) (cbor.RawMessage, error) {
	if leios.Announcement == nil {
		return encodeCborNull("Dijkstra Leios announcement")
	}
	if leios.Announcement.Size > math.MaxUint32 {
		return nil, fmt.Errorf(
			"leios announcement size exceeds uint32: %d",
			leios.Announcement.Size,
		)
	}
	raw, err := cbor.Encode([]any{
		leios.Announcement.Hash,
		leios.Announcement.Size,
	})
	if err != nil {
		return nil, fmt.Errorf("encode Dijkstra Leios announcement: %w", err)
	}
	return cbor.RawMessage(raw), nil
}

// encodeBlockCbor selects the era-correct raw-block envelope and encodes it.
//
// Alonzo through Conway carry invalid transaction indexes in the block body;
// Dijkstra moves validity onto each block transaction.
func encodeBlockCbor(
	era eraKind,
	header cbor.RawMessage,
	transactions []cbor.RawMessage,
	txBodies []cbor.RawMessage,
	witnessSets []cbor.RawMessage,
	metadataSet lcommon.TransactionMetadataSet,
	invalidTxs []uint,
	leiosCert *dijkstra.DijkstraLeiosCertificate,
) ([]byte, error) {
	if era == eraDijkstra {
		body, err := rawDijkstraBlockBodyForEncoding(
			transactions,
			leiosCert,
		)
		if err != nil {
			return nil, err
		}
		return cbor.Encode(rawDijkstraBlock{
			Header:    header,
			BlockBody: body,
		})
	}
	if !era.hasInvalidTxs() {
		return cbor.Encode(rawShelleyEraBlock{
			Header:                 header,
			TransactionBodies:      txBodies,
			TransactionWitnessSets: witnessSets,
			TransactionMetadataSet: metadataSet,
		})
	}
	if era.usesIndefInvalidList() {
		return cbor.Encode(rawAlonzoBlock{
			Header:                 header,
			TransactionBodies:      txBodies,
			TransactionWitnessSets: witnessSets,
			TransactionMetadataSet: metadataSet,
			InvalidTransactions:    invalidTransactionIndexesIndef(invalidTxs),
		})
	}
	return cbor.Encode(rawBabbageEraBlock{
		Header:                 header,
		TransactionBodies:      txBodies,
		TransactionWitnessSets: witnessSets,
		TransactionMetadataSet: metadataSet,
		InvalidTransactions:    invalidTxs,
	})
}

func encodeDijkstraBlockBodyCbor(
	transactions []cbor.RawMessage,
	leiosCert *dijkstra.DijkstraLeiosCertificate,
) ([]byte, error) {
	body, err := rawDijkstraBlockBodyForEncoding(
		transactions,
		leiosCert,
	)
	if err != nil {
		return nil, err
	}
	return cbor.Encode(body)
}

func rawDijkstraBlockBodyForEncoding(
	transactions []cbor.RawMessage,
	leiosCert *dijkstra.DijkstraLeiosCertificate,
) (rawDijkstraBlockBody, error) {
	if transactions == nil {
		transactions = []cbor.RawMessage{}
	}
	nullCert, err := encodeCborNull("Dijkstra certificate")
	if err != nil {
		return rawDijkstraBlockBody{}, err
	}
	leiosCertField := nullCert
	if leiosCert != nil {
		raw, err := leiosCert.MarshalCBOR()
		if err != nil {
			return rawDijkstraBlockBody{}, fmt.Errorf(
				"failed to encode Dijkstra Leios certificate: %w",
				err,
			)
		}
		leiosCertField = raw
	}
	return rawDijkstraBlockBody{
		Transactions:     transactions,
		LeiosCertificate: leiosCertField,
		PerasCertificate: nullCert,
	}, nil
}

func encodeCborNull(field string) (cbor.RawMessage, error) {
	raw, err := cbor.Encode(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to encode null %s: %w", field, err)
	}
	return cbor.RawMessage(raw), nil
}

func invalidTransactionIndexesIndef(indexes []uint) cbor.IndefLengthList {
	list := make(cbor.IndefLengthList, len(indexes))
	for i, index := range indexes {
		list[i] = index
	}
	return list
}
