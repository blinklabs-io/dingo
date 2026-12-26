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
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/byronupdate"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	byronconsensus "github.com/blinklabs-io/gouroboros/consensus/byron"
	"github.com/blinklabs-io/gouroboros/ledger"
	ledgerbyron "github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

type byronPBFTCache struct {
	config *byronconsensus.ByronConfig
	// noGenesisIssuers records a configured Byron genesis with no boot
	// stakeholders; see errByronNoGenesisIssuers.
	noGenesisIssuers bool
	state            byronPBFTState
	tip              ocommon.Point
	initialized      bool
}

type byronPBFTState struct {
	issuerState     byronconsensus.PBFTState
	delegationState byronconsensus.PBFTDelegationState
	// update is the Byron update-system state. It is left uninitialized
	// when no genesis protocol parameters were supplied, and then no update
	// payload is processed.
	update byronupdate.State
}

var errByronPBFTCurrentSlotUnavailable = errors.New(
	"byron PBFT current slot unavailable",
)

// errByronNoGenesisIssuers rejects every Byron block on a chain whose Byron
// genesis declares no boot stakeholders. OBFT assigns every Byron slot leader
// from that set, so no Byron main block can be valid there. An epoch-boundary
// block carries no PBFT signature and would otherwise pass header validation
// on the genesis anchor and slot bound alone, so it is refused as well: the
// only chains using this genesis shape hard-fork away from Byron at epoch 0,
// where the reference admits no Byron block of either kind.
var errByronNoGenesisIssuers = errors.New(
	"byron genesis declares no boot stakeholders, so this chain cannot contain Byron blocks",
)

func newByronPBFTCache(lsConfig LedgerStateConfig) (byronPBFTCache, error) {
	if lsConfig.CardanoNodeConfig == nil ||
		lsConfig.CardanoNodeConfig.ByronGenesis() == nil {
		return byronPBFTCache{}, nil
	}
	genesis := lsConfig.CardanoNodeConfig.ByronGenesis()
	// byronconsensus.NewPBFTDelegationState refuses an empty issuer set, but
	// cardano-node starts from exactly this genesis when it hard-forks away
	// from Byron at epoch 0. Record the shape instead of failing ledger-state
	// construction, and reject every Byron block on this chain instead; see
	// errByronNoGenesisIssuers.
	keyHashes, err := genesis.GenesisDelegateKeyHashes()
	if err != nil {
		return byronPBFTCache{}, fmt.Errorf(
			"build Byron PBFT config from genesis: %w",
			err,
		)
	}
	if len(keyHashes) == 0 {
		return byronPBFTCache{noGenesisIssuers: true}, nil
	}
	config, err := byronconsensus.NewByronConfigFromGenesis(genesis)
	if err != nil {
		return byronPBFTCache{}, fmt.Errorf(
			"build Byron PBFT config from genesis: %w",
			err,
		)
	}
	limit, configured, err := lsConfig.CardanoNodeConfig.PBFTSignatureLimit(
		config.SecurityParam,
	)
	if err != nil {
		return byronPBFTCache{}, fmt.Errorf(
			"read Byron PBFT signature threshold: %w",
			err,
		)
	}
	if configured {
		// gouroboros charges floor(k * numerator / denominator), so limit/k
		// reproduces the reference's Double-computed limit exactly.
		config.PBFTSignatureThresholdNumerator = limit
		config.PBFTSignatureThresholdDenominator = config.SecurityParam
	}
	return byronPBFTCache{config: &config}, nil
}

func (ls *LedgerState) byronPBFTConfig() (byronconsensus.ByronConfig, error) {
	if ls.byronPBFT.config != nil {
		return *ls.byronPBFT.config, nil
	}
	config, noGenesisIssuers, err := ls.byronPBFTGenesis()
	if err != nil {
		return byronconsensus.ByronConfig{}, err
	}
	if noGenesisIssuers {
		return byronconsensus.ByronConfig{}, errByronNoGenesisIssuers
	}
	if config == nil {
		return byronconsensus.ByronConfig{}, errors.New(
			"byron PBFT validation requires Byron genesis configuration",
		)
	}
	return *config, nil
}

// byronPBFTGenesis returns the cache's genesis-derived fields, deriving them
// from the ledger config for a LedgerState constructed without the cache.
// Header validation calls this without the ledger lock, which is safe only
// because NewLedgerState sets these two fields once; the cache's state, tip
// and initialized fields are written under the lock during apply and must not
// be read here.
func (ls *LedgerState) byronPBFTGenesis() (
	*byronconsensus.ByronConfig,
	bool,
	error,
) {
	if ls.byronPBFT.config != nil || ls.byronPBFT.noGenesisIssuers {
		return ls.byronPBFT.config, ls.byronPBFT.noGenesisIssuers, nil
	}
	cache, err := newByronPBFTCache(ls.config)
	if err != nil {
		return nil, false, err
	}
	return cache.config, cache.noGenesisIssuers, nil
}

func (ls *LedgerState) validateByronPBFTHeader(
	ctx context.Context,
	block ledger.Block,
	delegationState byronconsensus.PBFTDelegationState,
) (byronconsensus.PBFTIssuer, error) {
	if err := ls.validateByronPBFTHeaderCrypto(ctx, block); err != nil {
		return byronconsensus.PBFTIssuer{}, err
	}
	if block.Type() == ledgerbyron.BlockTypeByronEbb {
		return byronconsensus.PBFTIssuer{}, nil
	}
	header, ok := block.Header().(*ledgerbyron.ByronMainBlockHeader)
	if !ok || header == nil {
		return byronconsensus.PBFTIssuer{}, fmt.Errorf(
			"byron main block at slot %d has unexpected header type %T",
			block.SlotNumber(),
			block.Header(),
		)
	}
	config, err := ls.byronPBFTConfig()
	if err != nil {
		return byronconsensus.PBFTIssuer{}, err
	}
	config.GenesisDelegations = delegationState.ActiveDelegations()
	issuer, err := byronconsensus.ValidatePBFTHeader(header, config)
	if err != nil {
		return byronconsensus.PBFTIssuer{}, fmt.Errorf(
			"byron PBFT header verification failed at slot %d: %w",
			block.SlotNumber(),
			err,
		)
	}
	return issuer, nil
}

func (ls *LedgerState) validateByronPBFTHeaderCrypto(
	ctx context.Context,
	block ledger.Block,
) error {
	if block == nil {
		return errors.New(
			"cannot validate nil Byron PBFT block",
		)
	}
	// Header-only blocks cannot preserve the enclosing block discriminator, so
	// distinguish EBBs from main blocks by their concrete header type. Either
	// may be a typed-nil pointer, and every check below, including the slot in
	// their error messages, reads through the asserted header.
	header := block.Header()
	ebbHeader, isEbb := header.(*ledgerbyron.ByronEpochBoundaryBlockHeader)
	mainHeader, isMain := header.(*ledgerbyron.ByronMainBlockHeader)
	if header == nil || (isEbb && ebbHeader == nil) ||
		(isMain && mainHeader == nil) {
		return errors.New(
			"cannot validate a Byron PBFT block with a nil header",
		)
	}
	_, noGenesisIssuers, err := ls.byronPBFTGenesis()
	if err != nil {
		return err
	}
	if noGenesisIssuers {
		return fmt.Errorf(
			"byron block at slot %d: %w",
			block.SlotNumber(),
			errByronNoGenesisIssuers,
		)
	}
	// Every header entry point routes a Byron header here, and an unsigned
	// epoch-boundary header would otherwise pass on the anchor and slot bound
	// alone when it extends a post-Byron block.
	if err := ls.validateHeaderEraOrder(ctx, header); err != nil {
		return err
	}
	if isEbb {
		// An epoch 0 EBB can only be a chain's first block, so one seen
		// peer-relative while the primary chain is at origin, or verified
		// while the ledger has applied nothing, is held to the first-block
		// rules rather than read as following an existing block.
		if ls.isFirstByronHeader(block) ||
			(ebbHeader.ConsensusData.Epoch == 0 &&
				(ls.peerRelativeAtOrigin(block) ||
					ls.appliedAtLedgerOrigin(block))) {
			// An EBB's block number (Difficulty.Value) and slot (derived from
			// ConsensusData.Epoch) are independent fields: chain.firstBlockNumberValid
			// only constrains the former, and validateByronPBFTCurrentSlot only
			// rejects a future slot, not a past one. Without this, an EBB with
			// Difficulty 0, PrevBlock equal to the configured genesis hash, and
			// any past nonzero epoch would pass every other check here despite
			// skipping every epoch before it -- the first EBB of any Byron chain
			// is always epoch 0, unconditionally.
			if ebbHeader.ConsensusData.Epoch != 0 {
				return fmt.Errorf(
					"byron epoch-boundary block at slot %d: the first block "+
						"of a from-genesis chain must be epoch 0, got epoch %d",
					block.SlotNumber(),
					ebbHeader.ConsensusData.Epoch,
				)
			}
			if err := ls.validateByronGenesisAnchor(ebbHeader); err != nil {
				return err
			}
		} else if ebbHeader.ConsensusData.Epoch == 0 ||
			ebbHeader.HasGenesisTag() {
			// The reference reads an EBB's previous hash as a genesis hash
			// in epoch 0, or later when the deprecated 255 => "Genesis"
			// attribute is present, and a genesis hash cannot continue a
			// chain that already has a block (ChainValidationExpectedHeaderHash),
			// whatever its bytes.
			//
			// A peer-relative epoch 0 EBB is the first block of the chain the
			// peer delivers it on, whatever our own chain holds. Chained to a
			// genesis hash other than ours, it proves the peer is on another
			// Byron chain, and the anchor mismatch is the verdict rather than
			// the position of an EBB the peer never claimed follows our blocks.
			if hb, ok := block.(headerOnlyBlock); ok && hb.peerRelative &&
				ebbHeader.ConsensusData.Epoch == 0 {
				if err := ls.validateByronGenesisAnchor(ebbHeader); errors.Is(
					err,
					ErrByronGenesisMismatch,
				) {
					return err
				}
			}
			return fmt.Errorf(
				"byron epoch-boundary block at slot %d: previous hash is a "+
					"genesis hash but the chain already has a block",
				block.SlotNumber(),
			)
		}
		return ls.validateByronPBFTCurrentSlot(block)
	}
	// Only an epoch-boundary block may be the first block of a from-genesis
	// (or post-rollback-to-origin) chain. The chain package's own anchor
	// (chain.firstBlockNumberValid) only checks that the candidate's block
	// number is 0; it cannot also require the candidate to be an EBB, because
	// it has no notion of Byron block kinds at all. A PBFT-signed regular
	// block claiming block number 0 would otherwise pass that check and reach
	// the crypto verification below, which validates the signature but not
	// that this is the right kind of block to open the chain.
	if ls.isFirstByronHeader(block) {
		return fmt.Errorf(
			"byron block at slot %d: only an epoch-boundary block may be "+
				"the first block of a from-genesis chain",
			block.SlotNumber(),
		)
	}
	if !isMain {
		return fmt.Errorf(
			"byron main block at slot %d has unexpected header type %T",
			block.SlotNumber(),
			header,
		)
	}
	config, err := ls.byronPBFTConfig()
	if err != nil {
		return err
	}
	_, err = byronconsensus.ValidatePBFTHeaderCrypto(mainHeader, config)
	if err != nil {
		return fmt.Errorf(
			"byron PBFT header verification failed at slot %d: %w",
			block.SlotNumber(),
			err,
		)
	}
	if err := ls.validateByronPBFTCurrentSlot(block); err != nil {
		return err
	}
	return nil
}

// isFirstByronHeader reports whether block is the first header of a
// from-genesis (or post-rollback-to-origin) Byron chain: the primary chain has
// no applied block and no queued header precedes it. Chainsync verifies
// headers ahead of blockfetch applying any block, so the primary tip alone
// would call every header of the first batch a first block; the queued header
// chain is the anchor, as it is for chain.addBlockHeader's prev-hash check.
// Blockfetch re-verifies the queued first header itself, which stays first.
//
// A nil chain reports false rather than true. Production wiring always sets
// a chain before any header reaches this validation; a nil chain only occurs
// in a bare LedgerState built directly in a test, and treating that as
// "at origin" would force every such test to configure a Byron genesis hash
// it has no reason to care about.
//
// A peer-relative header (see headerOnlyBlock) is verified before it reaches
// the queue -- the EBB's own queueing event is delivered asynchronously, so the
// next header can be verified first -- and is never first here. The rule is
// enforced where headers enter the queue, and by blockfetch for a queued
// header not yet verified. Ledger apply finds the block already on the primary
// chain, so appliedAtLedgerOrigin identifies the first block there.
func (ls *LedgerState) isFirstByronHeader(block ledger.Block) bool {
	if hb, ok := block.(headerOnlyBlock); ok && hb.peerRelative {
		return false
	}
	ls.RLock()
	c := ls.chain
	ls.RUnlock()
	if c == nil {
		return false
	}
	return c.IsFirstOnHeaderChain(block.Hash().Bytes())
}

// peerRelativeAtOrigin reports whether block is a peer-relative header (see
// headerOnlyBlock) verified while the primary chain is still at origin.
func (ls *LedgerState) peerRelativeAtOrigin(block ledger.Block) bool {
	hb, ok := block.(headerOnlyBlock)
	if !ok || !hb.peerRelative {
		return false
	}
	ls.RLock()
	c := ls.chain
	ls.RUnlock()
	if c == nil {
		return false
	}
	tip := c.Tip()
	return tip.Point.Slot == 0 && len(tip.Point.Hash) == 0
}

// appliedAtLedgerOrigin reports whether block, other than a peer-relative
// header, is verified while the ledger tip is still at origin. Ledger apply
// finds the block already on the primary chain, so isFirstByronHeader reports
// false there; the reference likewise reads "the chain already has a block"
// from ledger state. It does not check the block's position: chain linkage
// (addBlockHeader, addBlockLocked) admits a block whose previous hash is not
// a local block hash only when the chain is at origin. A peer-relative header
// is handled by peerRelativeAtOrigin.
func (ls *LedgerState) appliedAtLedgerOrigin(block ledger.Block) bool {
	if hb, ok := block.(headerOnlyBlock); ok && hb.peerRelative {
		return false
	}
	snap := ls.loadTipSnapshot()
	if snap == nil {
		return false
	}
	tip := snap.currentTip
	return tip.Point.Slot == 0 && len(tip.Point.Hash) == 0
}

// ErrByronGenesisMismatch reports that a first Byron epoch-boundary block is
// chained to a genesis hash other than the configured one: the peer that sent
// it is on a different chain. It is returned only for that comparison, never
// for a missing local genesis hash or any other header failure.
var ErrByronGenesisMismatch = errors.New(
	"byron genesis hash mismatch",
)

// validateByronGenesisAnchor requires the first epoch-boundary block of a
// from-genesis (or post-rollback-to-origin) Byron chain to chain onto the
// configured Byron genesis hash. The reference tracks the previous hash as
// either the configured genesis hash or a prior header hash, and rejects a
// mismatch at the first block with ChainValidationGenesisHashMismatch. The
// chain package cannot enforce this itself -- it has no knowledge of the
// network's genesis hash (see chain.firstBlockNumberValid) -- so binding the
// anchor belongs here, in the ledger/config-aware layer.
//
// A ledger started from a snapshot or bulk import at a trusted non-origin
// point never reaches this function with an unanchored EBB: its primary
// chain and ledger tips are that trusted point, not origin, so neither
// isFirstByronHeader nor appliedAtLedgerOrigin reports true.
func (ls *LedgerState) validateByronGenesisAnchor(
	header *ledgerbyron.ByronEpochBoundaryBlockHeader,
) error {
	if ls.config.CardanoNodeConfig == nil {
		return errors.New(
			"byron genesis hash is not configured; cannot anchor the first epoch-boundary block",
		)
	}
	genesisHash := ls.config.CardanoNodeConfig.ByronGenesisHash
	if genesisHash == "" {
		return errors.New(
			"byron genesis hash is not configured; cannot anchor the first epoch-boundary block",
		)
	}
	if header == nil {
		return errors.New(
			"cannot anchor a nil Byron epoch-boundary block header",
		)
	}
	prevHash := header.PrevBlock.String()
	if prevHash != genesisHash {
		return fmt.Errorf(
			"%w: byron epoch-boundary block at slot %d: previous hash %s does not match configured Byron genesis hash %s",
			ErrByronGenesisMismatch,
			header.SlotNumber(),
			prevHash,
			genesisHash,
		)
	}
	return nil
}

func (ls *LedgerState) validateByronPBFTCurrentSlot(block ledger.Block) error {
	if ls.slotClock == nil {
		return fmt.Errorf(
			"%w: slot clock not initialized",
			errByronPBFTCurrentSlotUnavailable,
		)
	}
	slotTime, err := ls.slotClock.SlotToTime(block.SlotNumber())
	if err != nil && errors.Is(err, hardfork.ErrPastHorizon) {
		// The applied ledger has not reached this header's epoch yet, which
		// is a local lag, not a peer fault. Defer as the Praos path does, so
		// chainsync does not recycle the peer at every epoch boundary.
		return fmt.Errorf(
			"%w for header at slot %d: %w: %w",
			errByronPBFTCurrentSlotUnavailable,
			block.SlotNumber(),
			errHeaderVerificationDeferred,
			err,
		)
	}
	if err != nil {
		return fmt.Errorf(
			"%w for header at slot %d: %w",
			errByronPBFTCurrentSlotUnavailable,
			block.SlotNumber(),
			err,
		)
	}
	// The peer admission gate retains headers within the clock-skew allowance
	// until onset. This final guard must not apply that allowance again: doing
	// so would let a future header advance ledger state before its slot starts.
	// Compare onset directly, including slot zero before system start, without
	// requiring a forecast of the current wall-clock slot during catch-up.
	if now := time.Now(); slotTime.After(now) {
		return fmt.Errorf(
			"byron PBFT block slot %d is after current slot: slot onset is %s in the future",
			block.SlotNumber(),
			slotTime.Sub(now),
		)
	}
	return nil
}

func classifyByronPBFTApplyError(
	point ocommon.Point,
	err error,
	shouldValidate bool,
) error {
	if shouldValidate && !errors.Is(err, errByronPBFTCurrentSlotUnavailable) {
		return &headerValidationError{
			BlockPoint: point,
			Cause:      err,
		}
	}
	return err
}

func batchContainsByronBlocks(blocks []ledger.Block) bool {
	for _, block := range blocks {
		if block != nil && block.Era().Id == ledgerbyron.EraIdByron {
			return true
		}
	}
	return false
}

func (ls *LedgerState) byronPBFTStateAtTip(
	ctx context.Context,
	tip ocommon.Tip,
) (byronPBFTState, error) {
	config, err := ls.byronPBFTConfig()
	if err != nil {
		return byronPBFTState{}, err
	}
	if config.SecurityParam == 0 {
		return byronPBFTState{}, errors.New(
			"byron PBFT security parameter must be greater than zero",
		)
	}

	ls.RLock()
	cachedState := ls.byronPBFT.state
	cachedTip := ls.byronPBFT.tip
	cached := ls.byronPBFT.initialized
	ls.RUnlock()
	if cached && cachedTip.Slot == tip.Point.Slot &&
		bytes.Equal(cachedTip.Hash, tip.Point.Hash) {
		return cachedState, nil
	}
	genesisParams, err := ls.byronGenesisProtocolParameters()
	if err != nil {
		return byronPBFTState{}, err
	}
	state, err := newByronPBFTState(config, genesisParams)
	if err != nil {
		return byronPBFTState{}, err
	}
	if tip.Point.Slot == 0 && len(tip.Point.Hash) == 0 {
		return state, nil
	}
	if ls.chain == nil {
		return byronPBFTState{}, errors.New(
			"rebuild Byron PBFT state: primary chain is unavailable",
		)
	}

	rebuildStarted := time.Now()
	rebuildStart := ocommon.Point{}
	reusedCache := false
	var iter *chain.ChainIterator
	if cached && cachedTip.Slot < tip.Point.Slot {
		iter, err = ls.chain.FromPointContext(ctx, cachedTip, false)
		if err == nil {
			state = cachedState
			rebuildStart = cachedTip
			reusedCache = true
		} else if !errors.Is(err, models.ErrBlockNotFound) {
			return byronPBFTState{}, fmt.Errorf(
				"rebuild Byron PBFT state from cached tip %d/%x: %w",
				cachedTip.Slot,
				cachedTip.Hash,
				err,
			)
		}
	}
	if iter == nil {
		iter, err = ls.chain.FromPointContext(ctx, ocommon.Point{}, false)
		if err != nil {
			return byronPBFTState{}, fmt.Errorf(
				"rebuild Byron PBFT state through tip %d/%x: %w",
				tip.Point.Slot,
				tip.Point.Hash,
				err,
			)
		}
	}
	defer iter.Cancel()
	for {
		result, err := iter.Next(false)
		if errors.Is(err, chain.ErrIteratorChainTip) {
			return byronPBFTState{}, fmt.Errorf(
				"rebuild Byron PBFT state: canonical chain ended before tip %d/%x",
				tip.Point.Slot,
				tip.Point.Hash,
			)
		}
		if err != nil {
			return byronPBFTState{}, fmt.Errorf(
				"rebuild Byron PBFT state: walk canonical chain: %w",
				err,
			)
		}
		if result == nil {
			return byronPBFTState{}, errors.New(
				"rebuild Byron PBFT state: iterator returned nil result",
			)
		}
		if result.Block.Type != ledgerbyron.BlockTypeByronMain &&
			result.Block.Type != ledgerbyron.BlockTypeByronEbb {
			return byronPBFTState{}, fmt.Errorf(
				"rebuild Byron PBFT state: encountered non-Byron block at slot %d before Byron tip %d",
				result.Block.Slot,
				tip.Point.Slot,
			)
		}
		block, err := result.Block.Decode()
		if err != nil {
			return byronPBFTState{}, fmt.Errorf(
				"rebuild Byron PBFT state: decode block at slot %d: %w",
				result.Block.Slot,
				err,
			)
		}
		state, err = ls.advanceByronPBFTState(ctx, state, block, false)
		if err != nil {
			return byronPBFTState{}, fmt.Errorf(
				"rebuild Byron PBFT state: apply block at slot %d: %w",
				result.Block.Slot,
				err,
			)
		}
		if result.Block.Slot == tip.Point.Slot &&
			bytes.Equal(result.Block.Hash, tip.Point.Hash) {
			if ls.config.Logger != nil {
				ls.config.Logger.Debug(
					"rebuilt Byron PBFT state",
					"start_slot", rebuildStart.Slot,
					"tip_slot", tip.Point.Slot,
					"cached", reusedCache,
					"duration", time.Since(rebuildStarted),
				)
			}
			return state, nil
		}
	}
}

func newByronPBFTState(
	config byronconsensus.ByronConfig,
	genesisParams *eras.ByronProtocolParameters,
) (byronPBFTState, error) {
	issuerState, err := byronconsensus.NewPBFTStateFromConfig(nil, config)
	if err != nil {
		return byronPBFTState{}, err
	}
	delegationState, err := byronconsensus.NewPBFTDelegationState(config)
	if err != nil {
		return byronPBFTState{}, err
	}
	ret := byronPBFTState{
		issuerState:     issuerState,
		delegationState: delegationState,
	}
	if genesisParams != nil {
		ret.update = byronupdate.NewState(genesisParams)
	}
	return ret, nil
}

func (ls *LedgerState) advanceByronPBFTState(
	ctx context.Context,
	state byronPBFTState,
	block ledger.Block,
	shouldValidate bool,
) (byronPBFTState, error) {
	epoch, err := byronBlockEpoch(block)
	if err != nil {
		return byronPBFTState{}, err
	}
	config, err := ls.byronPBFTConfig()
	if err != nil {
		return byronPBFTState{}, err
	}
	flatSlot, err := byronFlatSlot(block, config.SecurityParam)
	if err != nil {
		return byronPBFTState{}, err
	}
	state.delegationState = state.delegationState.Tick(
		epoch,
		flatSlot,
	)
	var updateConfig byronupdate.Config
	if state.update.Initialized() {
		updateConfig = byronupdate.Config{
			ProtocolMagic:  config.ProtocolMagic,
			K:              config.SecurityParam,
			NumGenesisKeys: config.NumGenesisKeys,
		}
		state.update = state.update.Tick(updateConfig, flatSlot)
	}
	if shouldValidate {
		issuer, err := ls.validateByronPBFTHeader(
			ctx,
			block,
			state.delegationState,
		)
		if err != nil {
			return byronPBFTState{}, err
		}
		if block.Type() != ledgerbyron.BlockTypeByronEbb {
			state.issuerState, err = state.issuerState.Transition(
				issuer.GenesisKeyHash,
			)
			if err != nil {
				return byronPBFTState{}, err
			}
		}
	}
	if block.Type() == ledgerbyron.BlockTypeByronEbb {
		if state.update.Initialized() {
			state.update = state.update.Advance(flatSlot, block.BlockNumber())
		}
		return state, nil
	}
	header, ok := block.Header().(*ledgerbyron.ByronMainBlockHeader)
	if !ok || header == nil {
		return byronPBFTState{}, fmt.Errorf(
			"advance Byron PBFT state: block at slot %d has header type %T",
			block.SlotNumber(),
			block.Header(),
		)
	}
	if !shouldValidate {
		issuer, err := byronconsensus.PBFTIssuerFromHeader(header)
		if err != nil {
			return byronPBFTState{}, fmt.Errorf(
				"observe trusted Byron PBFT header at slot %d: %w",
				block.SlotNumber(),
				err,
			)
		}
		state.issuerState, err = state.issuerState.Observe(
			issuer.GenesisKeyHash,
		)
		if err != nil {
			return byronPBFTState{}, err
		}
	}
	mainBlock, ok := block.(*ledgerbyron.ByronMainBlock)
	if !ok || mainBlock == nil {
		return byronPBFTState{}, fmt.Errorf(
			"advance Byron PBFT delegation state: block at slot %d has type %T",
			block.SlotNumber(),
			block,
		)
	}
	// The update rules read the delegation map as ticked to this block's
	// slot, before its own delegation certificates are applied.
	delegateToGenesis := make(map[byronupdate.KeyHash]byronupdate.KeyHash)
	for genesis, delegate := range state.delegationState.ActiveDelegations() {
		delegateToGenesis[delegate] = genesis
	}
	dlgPayload, err := byronDelegationPayload(mainBlock)
	if err != nil {
		return byronPBFTState{}, fmt.Errorf(
			"apply Byron PBFT delegation payload at slot %d: %w",
			block.SlotNumber(),
			err,
		)
	}
	state.delegationState, err = state.delegationState.ApplyPayloadCbor(
		epoch,
		flatSlot,
		dlgPayload,
	)
	if err != nil {
		return byronPBFTState{}, fmt.Errorf(
			"apply Byron PBFT delegation payload at slot %d: %w",
			block.SlotNumber(),
			err,
		)
	}
	if !state.update.Initialized() {
		return state, nil
	}
	nextUpdate, err := applyByronUpdatePayload(
		state.update,
		byronupdate.Environment{
			Config:            updateConfig,
			DelegateToGenesis: delegateToGenesis,
		},
		mainBlock,
		header,
		flatSlot,
	)
	if err != nil {
		// Only a state built from the first block knows every registered
		// proposal; a partial one would reject valid votes for proposals
		// registered before its trusted start.
		if shouldValidate && state.update.Complete() {
			return byronPBFTState{}, fmt.Errorf(
				"apply Byron update payload at slot %d: %w",
				block.SlotNumber(),
				err,
			)
		}
		// A trusted block was accepted by the network, and a partial state
		// cannot judge one, so keep following the chain and record the
		// disagreement rather than refusing it.
		if ls.config.Logger != nil {
			ls.config.Logger.Warn(
				"skipping Byron update payload of trusted block",
				"slot", block.SlotNumber(),
				"error", err,
			)
		}
		nextUpdate = state.update.Advance(flatSlot, block.BlockNumber())
	}
	state.update = nextUpdate
	return state, nil
}

// applyByronUpdatePayload registers a main block's update proposal, votes
// and endorsement.
func applyByronUpdatePayload(
	update byronupdate.State,
	env byronupdate.Environment,
	block *ledgerbyron.ByronMainBlock,
	header *ledgerbyron.ByronMainBlockHeader,
	slot uint64,
) (byronupdate.State, error) {
	input := byronupdate.Block{
		Slot:    slot,
		BlockNo: block.BlockNumber(),
		Version: byronupdate.ProtocolVersion{
			Major: header.ExtraData.BlockVersion.Major,
			Minor: header.ExtraData.BlockVersion.Minor,
			Alt:   header.ExtraData.BlockVersion.Unknown,
		},
	}
	issuer, err := byronconsensus.PBFTIssuerFromHeader(header)
	if err != nil {
		return byronupdate.State{}, fmt.Errorf("block issuer: %w", err)
	}
	input.IssuerKeyHash = issuer.DelegateKeyHash
	proposals := block.Body.UpdPayload.Proposals
	switch len(proposals) {
	case 0:
	case 1:
		input.Proposal = &proposals[0]
	default:
		return byronupdate.State{}, fmt.Errorf(
			"update payload carries %d proposals, expected at most one",
			len(proposals),
		)
	}
	votes, err := byronUpdateVotes(block)
	if err != nil {
		return byronupdate.State{}, err
	}
	input.Votes = votes
	return update.Apply(env, input)
}

// byronUpdateVotes returns a main block's update votes parsed from the CBOR
// they arrived in; a vote's signature covers its proposal id's original
// encoding.
func byronUpdateVotes(
	block *ledgerbyron.ByronMainBlock,
) ([]*ledgerbyron.UpdateVote, error) {
	raw := block.Body.UpdPayloadCbor()
	if len(raw) == 0 {
		if len(block.Body.UpdPayload.Votes) > 0 {
			return nil, fmt.Errorf(
				"block body has %d update vote(s) but no preserved CBOR",
				len(block.Body.UpdPayload.Votes),
			)
		}
		return nil, nil
	}
	var payload []cbor.RawMessage
	if _, err := cbor.Decode(raw, &payload); err != nil {
		return nil, fmt.Errorf("decode update payload: %w", err)
	}
	if len(payload) != 2 {
		return nil, fmt.Errorf(
			"update payload has %d fields, expected 2",
			len(payload),
		)
	}
	var rawVotes []cbor.RawMessage
	if _, err := cbor.Decode(payload[1], &rawVotes); err != nil {
		return nil, fmt.Errorf("decode update votes: %w", err)
	}
	votes := make([]*ledgerbyron.UpdateVote, 0, len(rawVotes))
	for i, rawVote := range rawVotes {
		vote, err := ledgerbyron.ParseUpdateVote(rawVote)
		if err != nil {
			return nil, fmt.Errorf("update vote %d: %w", i, err)
		}
		votes = append(votes, vote)
	}
	return votes, nil
}

// byronFlatSlot returns a Byron block's slot as the reference numbers it:
// epoch * 10k plus the slot within the epoch.
func byronFlatSlot(block ledger.Block, securityParam uint64) (uint64, error) {
	epochSlots := 10 * securityParam
	switch header := block.Header().(type) {
	case *ledgerbyron.ByronMainBlockHeader:
		return header.ConsensusData.SlotId.Epoch*epochSlots +
			header.ConsensusData.SlotId.Slot, nil
	case *ledgerbyron.ByronEpochBoundaryBlockHeader:
		return header.ConsensusData.Epoch * epochSlots, nil
	default:
		return 0, fmt.Errorf(
			"byron block at slot %d has header type %T",
			block.SlotNumber(),
			block.Header(),
		)
	}
}

// byronGenesisProtocolParameters returns the Byron protocol parameters Byron
// genesis initializes the update system with, or nil without a Byron genesis.
func (ls *LedgerState) byronGenesisProtocolParameters() (
	*eras.ByronProtocolParameters,
	error,
) {
	if ls.config.CardanoNodeConfig == nil ||
		ls.config.CardanoNodeConfig.ByronGenesis() == nil {
		return nil, nil
	}
	params, err := eras.NewByronProtocolParametersFromGenesis(
		ls.config.CardanoNodeConfig.ByronGenesis(),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"load Byron genesis protocol parameters: %w",
			err,
		)
	}
	return params, nil
}

// byronDelegationPayload returns the block's delegation certificates as the
// CBOR they arrived in. A certificate's signature covers the wire encoding of
// its epoch field, so re-encoding a decoded certificate can produce bytes the
// issuer never signed; the preserved payload is what PBFTDelegationState needs
// to verify them.
func byronDelegationPayload(
	block *ledgerbyron.ByronMainBlock,
) ([]cbor.RawMessage, error) {
	raw := block.Body.DlgPayloadCbor()
	if len(raw) == 0 {
		// A body that never round-tripped through the CBOR decoder has no
		// preserved payload. That is only consistent with an empty payload;
		// anything else would mean silently dropping delegation certificates.
		if len(block.Body.DlgPayload) > 0 {
			return nil, fmt.Errorf(
				"block body has %d delegation certificate(s) but no preserved CBOR",
				len(block.Body.DlgPayload),
			)
		}
		return nil, nil
	}
	var payload []cbor.RawMessage
	if _, err := cbor.Decode(raw, &payload); err != nil {
		return nil, fmt.Errorf("decode delegation payload: %w", err)
	}
	return payload, nil
}

func byronBlockEpoch(block ledger.Block) (uint64, error) {
	switch header := block.Header().(type) {
	case *ledgerbyron.ByronMainBlockHeader:
		if header == nil {
			return 0, errors.New("nil Byron main-block header")
		}
		return header.ConsensusData.SlotId.Epoch, nil
	case *ledgerbyron.ByronEpochBoundaryBlockHeader:
		if header == nil {
			return 0, errors.New("nil Byron epoch-boundary header")
		}
		return header.ConsensusData.Epoch, nil
	default:
		return 0, fmt.Errorf(
			"byron block at slot %d has unexpected header type %T",
			block.SlotNumber(),
			block.Header(),
		)
	}
}

// validateByronShelleyTransition gates the move from Byron to the next era
// under a version trigger (TriggerAtVersion). ouroboros-consensus decides that
// transition from the Byron update state alone: translation happens in the
// epoch a stable candidate for the trigger's major version is adopted, even
// when the first Shelley block lands in a later epoch. A boundary block that
// leaves Byron before or without such a candidate is rejected, and so is a
// Byron block in or after the epoch the candidate takes effect. An epoch trigger
// (TestShelleyHardForkAtEpoch) is left to the era schedule.
func (ls *LedgerState) validateByronShelleyTransition(
	ctx context.Context,
	newEpoch uint64,
	blockEraID uint,
) (uint64, bool, error) {
	entry, ok := ls.byronVersionTriggerEntry()
	if !ok {
		return newEpoch, false, nil
	}
	state, err := ls.byronPBFTStateAtTip(ctx, ls.Tip())
	if err != nil {
		return 0, false, fmt.Errorf("check Byron transition: %w", err)
	}
	return ls.checkByronShelleyTransition(state, entry, newEpoch, blockEraID)
}

// byronVersionTriggerEntry returns the Byron era's shape entry when its
// successor is triggered by a protocol version, the case the transition gate
// covers.
func (ls *LedgerState) byronVersionTriggerEntry() (hardfork.ShapeEntry, bool) {
	entry, ok := ls.eraShape().EraForID(ledgerbyron.EraIdByron)
	if !ok || entry.NextEraTrigger.Kind != hardfork.TriggerAtVersion {
		return hardfork.ShapeEntry{}, false
	}
	return entry, true
}

// checkByronShelleyTransition applies the Byron-to-Shelley gate to state, the
// Byron PBFT state after the last block before the boundary. Fork candidate
// validation calls it with the state it has advanced along the candidate.
func (ls *LedgerState) checkByronShelleyTransition(
	state byronPBFTState,
	entry hardfork.ShapeEntry,
	newEpoch uint64,
	blockEraID uint,
) (uint64, bool, error) {
	// A state rebuilt from a trusted start after genesis cannot see the
	// candidate that start inherited, so it has no basis to refuse.
	if !state.update.Initialized() || !state.update.Complete() {
		return newEpoch, false, nil
	}
	config, err := ls.byronPBFTConfig()
	if err != nil {
		return 0, false, err
	}
	//nolint:gosec // a Byron protocol major version is a Word16
	major := uint16(entry.NextEraTrigger.Version)
	updateConfig := byronupdate.Config{
		ProtocolMagic:  config.ProtocolMagic,
		K:              config.SecurityParam,
		NumGenesisKeys: config.NumGenesisKeys,
	}
	if err := state.update.CheckTransition(
		updateConfig,
		major,
		newEpoch,
		blockEraID != ledgerbyron.EraIdByron,
	); err != nil {
		return 0, false, err
	}
	transitionEpoch, known := state.update.ShelleyTransitionEpoch(
		updateConfig,
		major,
	)
	if !known {
		return newEpoch, false, nil
	}
	return transitionEpoch, true, nil
}

// byronBlockPParams returns the protocol parameters a block validates
// against: for a Byron block, those its update state adopted for the block's
// epoch, which state has been ticked to; otherwise pparams.
func byronBlockPParams(
	block ledger.Block,
	state byronPBFTState,
	pparams lcommon.ProtocolParameters,
) lcommon.ProtocolParameters {
	if block.Era().Id != ledgerbyron.EraIdByron ||
		!state.update.Initialized() {
		return pparams
	}
	return state.update.AdoptedParams()
}
