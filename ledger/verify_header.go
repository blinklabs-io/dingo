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
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/blinklabs-io/dingo/chain"
	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/issuer"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/consensus"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	utxorpc "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

type genesisDelegation struct {
	genesisHash  []byte
	delegateHash []byte
	vrfHash      []byte
}

type genesisOverlaySlotStatus uint8

const (
	genesisOverlayNone genesisOverlaySlotStatus = iota
	genesisOverlayNonActive
	genesisOverlayActive
)

// headerOnlyBlock adapts a block header to the Block interface so we can
// run strict VRF/KES verification at chainsync-header time.
type headerOnlyBlock struct {
	header ledger.BlockHeader
	// peerRelative marks a header verified before it is queued on the local
	// header chain (peer announcements, chain selection), so "first block of
	// the chain" is not decidable from local state.
	peerRelative bool
}

// headerLedgerView names the ledger state a header's ledger-view inputs are
// read from: the electing stake snapshot, the producer's registered VRF key,
// the genesis delegates and the block size limits. The zero value is the
// selected chain's applied state. A fork header's view is the fork's
// intersection with the selected chain, because whatever the selected chain
// added after that point is not part of the fork.
type headerLedgerView struct {
	intersection ocommon.Point
	fork         bool
}

func forkLedgerView(intersection ocommon.Point) headerLedgerView {
	return headerLedgerView{
		intersection: ocommon.Point{
			Slot: intersection.Slot,
			Hash: bytes.Clone(intersection.Hash),
		},
		fork: true,
	}
}

// checkForecastHorizon defers a fork header that lies past the forecast
// horizon of its intersection, as the reference ChainSync client does
// (Shelley ledgerViewForecastAt: a forecast from a state whose tip is at slot
// s covers the slots before s + 1 + stability window). Inside the horizon the
// forecast is exact: the stake snapshot that elects the header was captured,
// every genesis delegation in force was certified, and the header epoch's
// protocol parameters were fixed at or before the intersection, so the
// selected chain's state read as of the intersection is the fork's own. Past
// the horizon the selected chain's later state says nothing about the fork,
// so the header waits until its intersection advances.
func (ls *LedgerState) checkForecastHorizon(
	block ledger.Block,
	view headerLedgerView,
) error {
	if !view.fork {
		return nil
	}
	window := ls.calculateStabilityWindowForEra(uint(block.Era().Id))
	limit := window
	if view.intersection.Slot != 0 || len(view.intersection.Hash) != 0 {
		limit = view.intersection.Slot + 1 + window
	}
	if block.SlotNumber() < limit {
		return nil
	}
	return fmt.Errorf(
		"%w: fork header at slot %d is past the forecast horizon "+
			"of its intersection at slot %d",
		errHeaderVerificationDeferred,
		block.SlotNumber(),
		view.intersection.Slot,
	)
}

var (
	errHeaderVerificationDeferred = errors.New(
		"header verification deferred",
	)
	errHeaderVerificationContextUnavailable = fmt.Errorf(
		"%w: ledger verification context is unavailable",
		errHeaderVerificationDeferred,
	)
	errHeaderVerificationContextChanged = fmt.Errorf(
		"%w: ledger verification context changed",
		errHeaderVerificationDeferred,
	)
	errEpochCacheForecastBoundary = errors.New(
		"epoch cache forecast crosses era boundary",
	)
	// errLeaderStakeSnapshotUnavailable marks a leader-stake snapshot that
	// dingo cannot answer from: the epoch's mark/active distribution is
	// missing, empty, or has no usable denominator. This is NEVER an
	// authoritative statement that the producer pool is ineligible -- the
	// reference node's nesPd is always populated, so an empty or absent
	// snapshot is a dingo-side data gap (pruned below the retention window,
	// unwritten during catch-up, or an incomplete import), not
	// cardano-ledger's VRFKeyUnknown. Header verification classifies it as
	// deferrable so the missing state is resolved rather than misreported as
	// pool absence. A pool absent from a *populated* snapshot is
	// a separate, authoritative rejection that never carries this sentinel.
	errLeaderStakeSnapshotUnavailable = errors.New(
		"leader stake snapshot unavailable",
	)
	// errPoolSnapshotPruned marks a leader-stake snapshot whose rows the
	// default pool-snapshot retention window has already deleted. It always
	// wraps errLeaderStakeSnapshotUnavailable. The header may be valid; the
	// node simply no longer holds the state to check it.
	errPoolSnapshotPruned = errors.New(
		"pool stake snapshot pruned by retention",
	)
	errVrfKeyRegistrationHistoryUnavailable = errors.New(
		"VRF key registration history unavailable",
	)
	// errEpochNonceUnavailable marks an epoch-cache entry that covers the
	// requested slot but has no published Praos nonce. Byron epochs always
	// have this shape; a post-Byron entry can also have it transiently while
	// nonce state catches up. It is distinct from a slot that is outside the
	// published cache entirely.
	errEpochNonceUnavailable = errors.New(
		"epoch has no nonce for slot",
	)
	// errBlockPipelineEta0Unavailable marks an epoch-cache entry with no
	// Praos nonce. This is expected for Byron and can be transient for later
	// eras; slots outside the published cache use
	// errHeaderVerificationDeferred instead.
	errBlockPipelineEta0Unavailable = errors.New(
		"block-processing pipeline: epoch nonce unavailable",
	)
	// errHeaderStateLookupFailed marks a failure to read the local state a
	// stateful header check needs. It says nothing about the header, so it
	// must never be attributed to the peer that supplied it.
	errHeaderStateLookupFailed = errors.New(
		"header state lookup failed",
	)
	// Invalid local genesis input does not establish that a peer supplied a
	// bad header.
	errHeaderLocalConfiguration = errors.New(
		"header local configuration invalid",
	)
	// ErrHeaderVerificationWithheld means chain selection cannot authenticate
	// a candidate yet. The peer is not at fault, but the header must not
	// influence selection until its chain-dependent state is reconstructable.
	ErrHeaderVerificationWithheld = errors.New(
		"header verification withheld from chain selection",
	)
)

// ErrHeaderBeyondForecastHorizon marks a header whose slot lies past the
// ledger's forecast horizon. Such an error also satisfies
// IsHeaderVerificationDeferred, but unlike the other deferred causes the
// header cannot be validated at all until the applied ledger advances, so it
// must not count for chain selection or reach blockfetch before then
// (ouroboros-consensus ChainSync.Client, OutsideForecastRange).
var ErrHeaderBeyondForecastHorizon = errors.New(
	"header beyond the ledger forecast horizon",
)

// ErrHeaderAncestryUnavailable means a peer header's retained predecessors
// cannot be reconstructed. It is deferred, not evidence of an invalid header.
// With no local block to apply, recovery requires re-delivery of that history
// rather than waiting for a ledger snapshot publication.
var ErrHeaderAncestryUnavailable = fmt.Errorf(
	"%w: retained header ancestry unavailable",
	errHeaderVerificationDeferred,
)

// headerStateLookupErr marks err, a failure reading local state, with
// errHeaderStateLookupFailed. models.ErrPoolNotFound is an answer rather than a
// failure and is returned unchanged.
func headerStateLookupErr(err error) error {
	if err == nil || errors.Is(err, models.ErrPoolNotFound) {
		return err
	}
	return fmt.Errorf("%w: %w", errHeaderStateLookupFailed, err)
}

// IsHeaderVerificationDeferred reports whether header-only verification could
// not proceed because required ledger state, retained peer ancestry, epoch
// data, or stake snapshot data is not available yet. errEpochNonceUnavailable
// is included: a cached
// epoch entry with no published nonce yet (Byron always, or a post-Byron
// epoch transiently) is the same "not ready, not proof of invalidity"
// condition as a slot outside the published cache entirely -- treating it as
// a hard failure would let a chain-selection or Leios-announcement caller
// wrongly reject and recycle an honest peer over a transient local gap
// instead of retrying once the nonce is published (matches how
// errBlockPipelineEta0Unavailable, which wraps the same sentinel, is already
// treated as non-fatal on the block-pipeline path).
func IsHeaderVerificationDeferred(err error) bool {
	return errors.Is(err, errHeaderVerificationDeferred) ||
		errors.Is(err, errEpochNonceUnavailable)
}

// IsHeaderVerificationContextTransient reports a snapshot publication or
// validation transition that requires retrying the same header against a
// stable ledger view. Unlike missing epoch data, this can settle without
// applying the header's own block.
func IsHeaderVerificationContextTransient(err error) bool {
	return errors.Is(err, errHeaderVerificationContextUnavailable) ||
		errors.Is(err, errHeaderVerificationContextChanged)
}

// IsHeaderVerificationWithheld reports that a header lacks enough
// chain-dependent context to be authenticated for chain selection. Callers
// retain its ancestry for later headers without observing or applying it.
func IsHeaderVerificationWithheld(err error) bool {
	return errors.Is(err, ErrHeaderVerificationWithheld)
}

func (b headerOnlyBlock) Header() ledger.BlockHeader { return b.header }
func (b headerOnlyBlock) Type() int                  { return 0 }
func (b headerOnlyBlock) Transactions() []lcommon.Transaction {
	return nil
}
func (b headerOnlyBlock) Utxorpc() (*utxorpc.Block, error) { return nil, nil }

func (b headerOnlyBlock) Hash() lcommon.Blake2b256 { return b.header.Hash() }

func (b headerOnlyBlock) PrevHash() lcommon.Blake2b256 { return b.header.PrevHash() }

func (b headerOnlyBlock) BlockNumber() uint64 { return b.header.BlockNumber() }

func (b headerOnlyBlock) SlotNumber() uint64 { return b.header.SlotNumber() }

func (b headerOnlyBlock) IssuerVkey() lcommon.IssuerVkey { return b.header.IssuerVkey() }

func (b headerOnlyBlock) BlockBodySize() uint64 { return b.header.BlockBodySize() }

func (b headerOnlyBlock) Era() lcommon.Era { return b.header.Era() }

func (b headerOnlyBlock) Cbor() []byte { return b.header.Cbor() }
func (b headerOnlyBlock) BlockBodyHash() lcommon.Blake2b256 {
	return b.header.BlockBodyHash()
}

// ValidateBlockHeaderCrypto validates a header using the current ledger
// state.  It is used by protocol handlers that receive a header without its
// block body (for example LeiosNotify announcements) and must not let an
// unauthenticated header influence shared state.
func (ls *LedgerState) ValidateBlockHeaderCrypto(
	header ledger.BlockHeader,
) error {
	if header == nil {
		return errors.New("nil block header")
	}
	return ls.verifyBlockHeaderCryptoWithEpochAdvance(context.Background(),
		headerOnlyBlock{header: header, peerRelative: true},
		false,
		false,
	)
}

// ShouldVerifyChainSelectionHeaderCrypto reports whether the header at point
// is eligible to have its cryptography verified right now via
// ValidateChainSelectionHeaderCrypto. Verification is skipped only for a
// block an imported Mithril snapshot certified, since it was authenticated
// by the certificate chain during import and the restored database does not
// retain every historical epoch nonce. Coverage is decided by point, not
// slot: a peer chooses the slot its header carries. It is not
// exempted merely because bulk historical/catch-up loading has not yet
// enabled live validation. A caller that skips verification because this
// returns false must still treat the header as eligible, not reject it -- the
// same trust boundary the ledger's own pipeline already extends to this data.
//
// Unlike shouldEnforceBlockPipelineCrypto (the ledger's own chainsync
// header-queue gate), this does NOT also skip when the epoch nonce isn't
// cached yet: that gate can rely on a later retry once the nonce becomes
// available, but chain selection has no such retry -- a header this
// returns false for is never re-verified. ValidateChainSelectionHeaderCrypto
// already handles a not-yet-available epoch by returning a deferred error
// (see IsHeaderVerificationDeferred) rather than failing, so it's always
// safe to attempt verification here and let the verifier decide. A deferred
// result must remain outside chain selection until a later header verifies.
func (ls *LedgerState) ShouldVerifyChainSelectionHeaderCrypto(
	point ocommon.Point,
) bool {
	return !ls.pointCoveredByMithril(point)
}

// HeaderVerificationPending reports whether the header of the block at point
// still has to be verified when the ledger applies it, so nothing may rely on
// the header being valid before then. Apply consumes the in-memory marker
// before it verifies, so the durable marker, cleared only once the check
// passes, keeps a header pending while it is checked and after it is rejected.
// An unreadable marker counts as pending.
func (ls *LedgerState) HeaderVerificationPending(point ocommon.Point) bool {
	required, _, err := ls.deferredHeaderValidationRequiredWithMode(point, false)
	return err != nil || required
}

// ValidateChainSelectionHeaderCrypto verifies a header's VRF/KES cryptography
// and, where the local ledger's stake/pool state has already caught up to
// the header's epoch, its leader eligibility. It lets chain selection require
// that a peer-reported header has passed the same checks as the applied
// chain before the header is allowed to influence Genesis density or
// corroboration, independent of whether that header will ever
// be applied to the ledger.
//
// It never advances the shared epoch cache (matching ValidateBlockHeaderCrypto's
// no-mutation contract for header-only validation), but unlike
// ValidateBlockHeaderCrypto it tolerates ledger state that has not yet caught
// up to the header's slot: that is the normal condition for a peer
// legitimately racing ahead of local ledger application during fast sync or
// Genesis bootstrap. Use IsHeaderVerificationDeferred to distinguish that
// case (the peer is not at fault, but the header is not selection-eligible)
// from a header this node can already prove is invalid.
func (ls *LedgerState) ValidateChainSelectionHeaderCrypto(
	header ledger.BlockHeader,
) error {
	return ls.validateChainSelectionHeaderCrypto(
		context.Background(),
		ouroboros.ConnectionId{},
		header,
		false,
	)
}

// ValidatePeerChainSelectionHeaderCrypto verifies a peer header against the
// nonce and operational-certificate state of the candidate chain that
// delivered it. A fork that diverges before the candidate nonce freezes can
// have a different nonce in the next epoch, even while it remains within the
// rollback window.
func (ls *LedgerState) ValidatePeerChainSelectionHeaderCrypto(
	connId ouroboros.ConnectionId,
	header ledger.BlockHeader,
) error {
	return ls.validatePeerChainSelectionHeaderCrypto(
		context.Background(), connId, header,
	)
}

func (ls *LedgerState) validatePeerChainSelectionHeaderCrypto(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	header ledger.BlockHeader,
) error {
	mu := ls.peerHeaderVerificationLock(connId)
	mu.Lock()
	defer mu.Unlock()
	return ls.validateChainSelectionHeaderCrypto(
		ctx,
		connId,
		header,
		true,
	)
}

func (ls *LedgerState) peerHeaderVerificationLock(
	connId ouroboros.ConnectionId,
) *sync.Mutex {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(connIdKey(connId)))
	return &ls.peerHeaderVerificationMutex[hash.Sum32()%64]
}

func (ls *LedgerState) validateChainSelectionHeaderCrypto(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	header ledger.BlockHeader,
	peerRelative bool,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if header == nil {
		return errors.New("nil block header")
	}
	if err := ls.validateSupportedHeaderProtocolVersion(header); err != nil {
		return err
	}
	// A header the ledger has applied was fully verified then. Re-verifying
	// it here can fail only because the state it needs (pool snapshots older
	// than the retention window) has since been pruned. The point carries the
	// header hash, so a match is the same header. Holding the point alone is
	// not enough: a block can join the chain with its state checks deferred
	// until the ledger reaches it, so the ledger tip must also cover the slot.
	if ls.headerApplied(ctx, header) {
		return nil
	}
	if peerRelative {
		snapshot, _ := ls.loadConsensusAndTipSnapshots()
		if snapshot == nil {
			return errHeaderVerificationContextUnavailable
		}
		epochNonce, epoch, intersection, fork, err := ls.peerChainSelectionEpochNonce(
			ctx,
			connId,
			header,
			snapshot,
		)
		if err != nil {
			return err
		}
		if fork {
			cache := snapshot.epochCache
			if _, ok := epochByIDInCache(cache, epoch.EpochId); !ok {
				// The epoch is a forecast one that the fork's own ancestry
				// produced; its nonce is the fork's, not the ledger's.
				forecast, ok := ls.forecastEpochCacheThrough(
					snapshot,
					header.SlotNumber(),
				)
				if !ok {
					return fmt.Errorf(
						"%w: forecast epoch %d is unavailable",
						errHeaderVerificationDeferred,
						epoch.EpochId,
					)
				}
				for i := range forecast {
					if forecast[i].EpochId == epoch.EpochId {
						forecast[i].Nonce = cloneNonce(epochNonce)
					}
				}
				cache = forecast
			}
			block := headerOnlyBlock{header: header, peerRelative: true}
			if err := ls.verifyBlockHeaderStatelessCryptoWithEpochNonce(
				ctx,
				block,
				epoch,
				epochNonce,
			); err != nil {
				return err
			}
			err = ls.verifySelectedBlockHeaderStateWithCache(
				ctx,
				block,
				epoch.EpochId,
				cache,
				epochNonce,
				intersection,
			)
		} else {
			err = ls.verifyBlockHeaderCryptoWithEpochAdvance(
				ctx,
				headerOnlyBlock{header: header, peerRelative: true},
				false,
				true,
			)
		}
		if err = chainSelectionHeaderStateError(err); err != nil {
			return err
		}
		return ls.validatePeerForkOpCertCounters(
			ctx,
			connId,
			header,
		)
	}
	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		ctx,
		headerOnlyBlock{header: header, peerRelative: true},
		false,
		true,
	)
	return chainSelectionHeaderStateError(err)
}

func chainSelectionHeaderStateError(err error) error {
	if errors.Is(err, errPoolSnapshotPruned) {
		return fmt.Errorf("%w: %w", errHeaderVerificationDeferred, err)
	}
	return err
}

func (ls *LedgerState) verifyBlockHeaderStatelessCryptoWithEpochNonce(
	ctx context.Context,
	block ledger.Block,
	epoch models.Epoch,
	epochNonce []byte,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if block.Era().Id == byron.EraIdByron {
		return ls.validateByronPBFTHeaderCrypto(ctx, block)
	}
	if len(epochNonce) != lcommon.Blake2b256Size {
		return fmt.Errorf(
			"%w: candidate epoch %d nonce has length %d",
			errHeaderVerificationDeferred,
			epoch.EpochId,
			len(epochNonce),
		)
	}
	// Verification reads the body CBOR and decoded KES and opcert fields,
	// which the stored header CBOR, and so the header hash, does not bind.
	// Key the verdict by the replay identity, which covers all of them. A
	// header without its stored CBOR is never cached.
	var identity []byte
	if len(block.Header().Cbor()) > 0 {
		if id, err := replayHeaderIdentity(block); err == nil {
			identity = id.Bytes()
		}
	}
	if ls.statelessHeaderVerdicts.contains(identity, epochNonce) {
		return nil
	}
	slotsPerKesPeriod := ls.SlotsPerKESPeriod()
	if slotsPerKesPeriod == 0 {
		return fmt.Errorf(
			"%w: Shelley genesis is unavailable for candidate header verification",
			errHeaderLocalConfiguration,
		)
	}
	if err := verifyBlockHeaderHex(
		block,
		hex.EncodeToString(epochNonce),
		slotsPerKesPeriod,
		ls.maxKESEvolutions(),
		ls.PQConfig(),
		ls.opCertReuseLookupFor(ctx, block.Header()),
		ls.vrfFree(),
	); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := verifyOpCertHeaderCrypto(
		block.Header(),
		block.SlotNumber(),
		slotsPerKesPeriod,
		ls.maxKESEvolutions(),
		ls.PQConfig(),
	); err != nil {
		return fmt.Errorf(
			"block header verification failed at slot %d: %w",
			block.SlotNumber(),
			err,
		)
	}
	ls.recordOpCertAncestor(block.Header())
	ls.statelessHeaderVerdicts.add(identity, epochNonce)
	return nil
}

// ValidatePeerChainSelectionHeaderCryptoWithGeneration validates a header
// against connection-scoped ancestry and returns the immutable ledger-state
// generation used by that validation. A concurrent publication makes the
// verdict non-reusable and is reported as a deferred result so callers can
// retry it at ledger admission.
func (ls *LedgerState) ValidatePeerChainSelectionHeaderCryptoWithGeneration(
	connId ouroboros.ConnectionId,
	header ledger.BlockHeader,
) (uint64, error) {
	return ls.validatePeerChainSelectionHeaderCryptoWithGeneration(
		context.Background(), connId, header,
	)
}

func (ls *LedgerState) validatePeerChainSelectionHeaderCryptoWithGeneration(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	header ledger.BlockHeader,
) (uint64, error) {
	return ls.withStableHeaderVerificationContext(func() error {
		return ls.validatePeerChainSelectionHeaderCrypto(ctx, connId, header)
	})
}

// ValidateChainSelectionHeaderCryptoWithGeneration validates a header and
// returns the immutable ledger-state generation used by that validation. A
// concurrent publication makes the verdict non-reusable and is reported as a
// deferred result so callers can retry it at ledger admission.
func (ls *LedgerState) ValidateChainSelectionHeaderCryptoWithGeneration(
	header ledger.BlockHeader,
) (uint64, error) {
	return ls.withStableHeaderVerificationContext(func() error {
		return ls.ValidateChainSelectionHeaderCrypto(header)
	})
}

func (ls *LedgerState) withStableHeaderVerificationContext(
	verify func() error,
) (uint64, error) {
	beforeConsensus := ls.loadConsensusSnapshot()
	beforeTip := ls.loadTipSnapshot()
	if ls.txValidationTransitions.Load() != 0 ||
		beforeConsensus == nil || beforeTip == nil ||
		beforeConsensus.generation != beforeTip.generation {
		return 0, errHeaderVerificationContextUnavailable
	}
	if err := verify(); err != nil {
		return 0, err
	}
	ls.txValidationCommitMutex.RLock()
	defer ls.txValidationCommitMutex.RUnlock()
	afterConsensus := ls.loadConsensusSnapshot()
	afterTip := ls.loadTipSnapshot()
	if ls.txValidationTransitions.Load() != 0 ||
		beforeConsensus != afterConsensus || beforeTip != afterTip ||
		afterConsensus == nil || afterTip == nil ||
		afterConsensus.generation != afterTip.generation {
		return 0, errHeaderVerificationContextChanged
	}
	return beforeConsensus.generation, nil
}

// headerApplied reports whether the ledger has applied header: its point is on
// the chain and the published ledger tip has reached its slot. An unpublished
// tip counts as not applied, so the header is verified.
func (ls *LedgerState) headerApplied(
	ctx context.Context,
	header ledger.BlockHeader,
) bool {
	held, _ := ls.headerAppliedSettled(ctx, header)
	return held
}

func (ls *LedgerState) headerAppliedSettled(
	ctx context.Context,
	header ledger.BlockHeader,
) (bool, bool) {
	if ls.chain == nil {
		return false, true
	}
	tip := ls.loadTipSnapshot()
	if tip == nil || tip.currentTip.Point.Slot < header.SlotNumber() {
		return false, true
	}
	return ls.chain.HoldsPointSettled(ctx, ocommon.NewPoint(
		header.SlotNumber(),
		header.Hash().Bytes(),
	))
}

// verifyBlockHeader performs cryptographic verification of a block header.
// This includes VRF proof verification and KES signature verification.
// Byron-era blocks are skipped here because this helper has only Praos
// parameters. The stateless header path validates their PBFT signatures
// and issuer state through the configured Byron genesis.
//
// Parameters:
//   - block: the block whose header to verify
//   - epochNonce: the epoch nonce (eta0) for VRF verification
//   - slotsPerKesPeriod: number of slots per KES period from Shelley genesis
//   - maxKesEvolutions: maximum KES key evolutions from Shelley genesis
//
// Returns an error if verification fails, nil if the block passes
// verification or is a Byron-era block (validated by the LedgerState wrapper).
func verifyBlockHeaderHex(
	block ledger.Block,
	epochNonceHex string,
	slotsPerKesPeriod uint64,
	maxKesEvolutions uint64,
	pq *pqcrypto.Config,
	reuse *opCertReuseLookup,
	vrfFree bool,
) error {
	// Skip Byron-era blocks - they use PBFT consensus, not Praos,
	// and do not have VRF/KES/OpCert fields
	if block.Era().Id == byron.EraIdByron {
		return nil
	}

	// Epoch nonce is required for post-Byron blocks
	if epochNonceHex == "" {
		return fmt.Errorf(
			"epoch nonce not available for block at slot %d",
			block.SlotNumber(),
		)
	}

	// Use gouroboros VerifyBlock for VRF + KES verification.
	// We skip body hash validation, transaction validation, and stake
	// pool validation here because:
	// - Body hash validation requires full block CBOR which may not
	//   always be available at this stage
	// - Transaction validation requires full ledger state and protocol
	//   parameters which are handled elsewhere
	// - Stake pool validation requires pool registration lookups
	//   which are handled elsewhere
	// - Block-wide limits need protocol parameters, which this stateless
	//   check is not given, and gouroboros fails closed when limits are
	//   required without them; the ledger apply path checks them
	config := lcommon.VerifyConfig{
		SkipBodyHashValidation:    true,
		SkipTransactionValidation: true,
		SkipStakePoolValidation:   true,
		SkipBlockLimitsValidation: true,
		MaxKesEvolutions:          maxKesEvolutions,
		PQ:                        pq,
		VRFFree:                   vrfFree,
	}
	if reuse != nil {
		config.LookupIntroducedOpCert = reuse.lookup
	}

	header, err := normalizeHeaderVrfFieldsFromBodyCbor(block.Header())
	if err != nil {
		return fmt.Errorf(
			"block header verification failed at slot %d: "+
				"normalize VRF fields from header body CBOR: %w",
			block.SlotNumber(),
			err,
		)
	}
	// VerifyBlock checks the leader VRF and, for Shelley-through-Alonzo
	// headers, the separate nonce VRF certificate against the same epoch
	// nonce (gouroboros verifyNonceVrf). TestVerifyBlockHeaderTPraosNonceVRF
	// pins that it rejects a nonce certificate from another key or with an
	// altered proof.
	isValid, _, _, _, err := ledger.VerifyBlock(
		headerOnlyBlock{header: header},
		epochNonceHex,
		slotsPerKesPeriod,
		config,
	)
	if err != nil {
		return fmt.Errorf(
			"block header verification failed at slot %d: %w",
			block.SlotNumber(),
			reuse.verdictError(err),
		)
	}
	if !isValid {
		return fmt.Errorf(
			"block header verification returned invalid at slot %d",
			block.SlotNumber(),
		)
	}

	return nil
}

// verifyBlockHeaderCryptoWithEpochAdvance delegates header validation to
// the configured consensus provider, or to Praos when none is configured.
//
// This is called from the blockfetch path (processBlockEvents) before
// blocks are handed to the ledger processing pipeline. It performs
// epoch-aware parameter lookup: the block's slot is matched against the
// full epoch cache to find the correct epoch nonce, so blocks that
// arrive during or after an epoch transition are always verified against
// the right epoch's parameters.
//
// If no epoch with a valid nonce can be found for the block's slot
// (e.g., the epoch rollover has not yet been processed), the block is
// rejected rather than silently skipping verification. This prevents
// an attacker from forging headers that bypass verification by
// targeting the epoch boundary window.
func (ls *LedgerState) verifyBlockHeaderCryptoWithEpochAdvance(
	ctx context.Context,
	block ledger.Block,
	allowEpochCacheAdvance bool,
	allowStateDefer bool,
) (err error) {
	ctx, span := tracing.StartHeader(
		ctx,
		tracing.StageHeaderValidated,
		"block.header_validated",
		block,
	)
	defer func() { tracing.End(span, err) }()
	if ls.config.Consensus == nil {
		return ls.ValidatePraosHeader(
			ctx,
			block,
			allowEpochCacheAdvance,
			allowStateDefer,
		)
	}
	return ls.config.Consensus.ValidateHeader(
		ctx,
		ls,
		block,
		allowEpochCacheAdvance,
		allowStateDefer,
	)
}

// ValidatePraosHeader runs Dingo's Praos header checks against ledger-owned
// state. Consensus providers call this entry point rather than duplicating
// nonce, epoch, stake, or rollback state.
func (ls *LedgerState) ValidatePraosHeader(
	ctx context.Context,
	block ledger.Block,
	allowEpochCacheAdvance bool,
	allowStateDefer bool,
) error {
	epoch, epochCache, err := ls.verifyBlockHeaderStatelessCryptoWithCache(ctx,
		block,
		allowEpochCacheAdvance,
	)
	if err != nil {
		return err
	}
	return ls.verifyBlockHeaderStateInView(
		ctx,
		block, epoch.EpochId, epochCache, allowStateDefer,
		headerLedgerView{},
	)
}

func (ls *LedgerState) verifyBlockHeaderStateWithEpochAdvance(
	ctx context.Context,
	block ledger.Block,
	allowEpochCacheAdvance bool,
	allowStateDefer bool,
) error {
	if block.Era().Id == byron.EraIdByron {
		return nil
	}
	epoch, epochCache, err := ls.headerVerificationEpochForBlockWithCache(
		ctx, block, allowEpochCacheAdvance,
	)
	if err != nil {
		return err
	}
	return ls.verifyBlockHeaderStateWithCache(
		ctx,
		block, epoch.EpochId, epochCache, allowStateDefer,
	)
}

func (ls *LedgerState) verifyBlockHeaderStatelessCryptoWithCache(
	ctx context.Context,
	block ledger.Block,
	allowEpochCacheAdvance bool,
) (models.Epoch, []models.Epoch, error) {
	// Byron uses PBFT rather than Praos. Validate its exact signature,
	// configured genesis issuer, protocol magic, and current-slot bound before
	// avoiding the Praos epoch/nonce lookups below. Ordered active-delegation
	// and issuer-window checks run during ledger application because parallel
	// pre-validation cannot see earlier blocks in the same batch.
	if block.Era().Id == byron.EraIdByron {
		err := ls.validateByronPBFTHeaderCrypto(ctx, block)
		return models.Epoch{}, nil, err
	}

	blockSlot := block.SlotNumber()
	epoch, epochCache, err := ls.headerVerificationEpochForBlockWithCache(
		ctx, block, allowEpochCacheAdvance,
	)
	if err != nil {
		return models.Epoch{}, nil, err
	}

	slotsPerKesPeriod := ls.SlotsPerKESPeriod()
	if slotsPerKesPeriod == 0 {
		return models.Epoch{}, nil, fmt.Errorf(
			"shelley genesis not available for block header verification at slot %d",
			blockSlot,
		)
	}

	nonce := ls.epochNonceHex(epoch.EpochId, epoch.Nonce)
	maxEvolutions := ls.maxKESEvolutions()
	if ls.config.VerifyReplayHeaders {
		if result, ok := replayHeaderVerificationFrom(
			ctx, block, epoch.EpochId, nonce, slotsPerKesPeriod, maxEvolutions,
		); ok {
			if result.panicked {
				panic(result.panicValue)
			}
			if result.err != nil {
				return models.Epoch{}, nil, result.err
			}
			return epoch, epochCache, nil
		}
	}
	if err := verifyHeaderCryptoParameters(
		block, nonce, slotsPerKesPeriod, maxEvolutions, ls.PQConfig(),
		ls.opCertReuseLookupFor(ctx, block.Header()),
		ls.vrfFree(),
	); err != nil {
		return models.Epoch{}, nil, err
	}
	ls.recordOpCertAncestor(block.Header())
	return epoch, epochCache, nil
}

func verifyHeaderCryptoParameters(
	block ledger.Block,
	nonce string,
	slotsPerKesPeriod, maxEvolutions uint64,
	pq *pqcrypto.Config,
	reuse *opCertReuseLookup,
	vrfFree bool,
) error {
	if err := verifyBlockHeaderHex(
		block,
		nonce,
		slotsPerKesPeriod,
		maxEvolutions,
		pq,
		reuse,
		vrfFree,
	); err != nil {
		return err
	}

	// Validate the operational certificate's cold-key signature and KES
	// period expiry. This is the stateless half of inbound opcert validation;
	// the counter-monotonicity check lives in the block-apply transaction.
	if err := verifyOpCertHeaderCrypto(
		block.Header(),
		block.SlotNumber(),
		slotsPerKesPeriod,
		maxEvolutions,
		pq,
	); err != nil {
		return fmt.Errorf(
			"block header verification failed at slot %d: %w",
			block.SlotNumber(),
			err,
		)
	}
	return nil
}

// validateHeaderEraOrder rejects a non-nil header whose era precedes the era
// of the header or block it extends (chain.ErrEraRegression). The parent is
// resolved only when it is the primary chain's header tip or block tip, which
// covers every header this node would admit; a header extending anything else
// is checked against its concrete parent at chain admission and by the inbound
// block envelope.
func (ls *LedgerState) validateHeaderEraOrder(
	ctx context.Context,
	header ledger.BlockHeader,
) error {
	parentEra, found, err := ls.chain.ParentEra(ctx, header.PrevHash().Bytes())
	if err != nil {
		// Failing to load a local block says nothing about the peer's header.
		return fmt.Errorf(
			"%w: resolve parent era: %w",
			errHeaderVerificationDeferred,
			err,
		)
	}
	if !found {
		return nil
	}
	if err := chain.CheckEraOrder(header.Era().Id, parentEra); err != nil {
		return fmt.Errorf(
			"block header at slot %d: %w",
			header.SlotNumber(),
			err,
		)
	}
	return nil
}

func (ls *LedgerState) headerVerificationEpoch(
	ctx context.Context,
	blockSlot uint64,
	allowEpochCacheAdvance bool,
) (models.Epoch, error) {
	// The epoch cache can be forecast forward for near-future headers, but it
	// must never be advanced past the HFC safe zone or a known era boundary.
	// Resolve known epochs without requiring forecast configuration. Only
	// future slots need the immutable summary before cache mutation, and
	// checking it first surfaces ErrPastHorizon before ensureEpochForSlot
	// mutates any forecasted nonce state.
	_, cachedEpochErr := ls.epochForSlot(blockSlot)
	if snapshot := ls.loadConsensusSnapshot(); cachedEpochErr != nil &&
		snapshot != nil && len(snapshot.epochCache) > 0 {
		summary, err := ls.HardForkSummary()
		if err != nil {
			// A summary that cannot be BUILT says nothing about the header:
			// the era shape, the genesis it is derived from, or the epoch
			// cache is unavailable, all of which are local faults. Byron
			// genesis alone is enough to reach here, because
			// eras.BuildShapeForEras builds Byron era params for every
			// config while ByronGenesisFile is optional. Since
			// ouroboros/chainsync.go routes every non-deferred header error
			// to ConnectionRecycleRequestedEvent, returning this unwrapped
			// recycles the honest peer that served the header and stalls
			// catch-up at each epoch boundary. Classify it as deferred so
			// the block stays queued for in-order re-verification instead.
			return models.Epoch{}, fmt.Errorf(
				"%w: block header verification deferred: "+
					"build forecast for slot %d: %w",
				errHeaderVerificationDeferred,
				blockSlot,
				err,
			)
		}
		if _, err := summary.SlotToEpoch(blockSlot); err != nil {
			if errors.Is(err, hardfork.ErrPastHorizon) {
				// A header past the forecast horizon cannot be verified yet:
				// the applied ledger has not advanced far enough to know its
				// epoch and nonce. This is a deferred condition, not a peer
				// fault. Classify it as deferred so the block stays queued for
				// in-order re-verification once the applied tip advances into
				// range (preserving the no-apply-past-horizon guard), instead
				// of being treated as a crypto failure that recycles the honest
				// peer. Recycling on past-horizon starves the peer pool the
				// block and Leios endorser-block fetch depend on and deadlocks
				// catch-up at epoch boundaries; the chainsync recycle paths skip
				// deferred errors. ErrHeaderBeyondForecastHorizon lets
				// chainsync tell this cause apart and hold the header back.
				return models.Epoch{}, fmt.Errorf(
					"%w: %w: block header verification deferred past era "+
						"horizon at slot %d: %w",
					errHeaderVerificationDeferred,
					ErrHeaderBeyondForecastHorizon,
					blockSlot,
					err,
				)
			}
			return models.Epoch{}, fmt.Errorf(
				"block header verification rejected: forecast slot %d: %w",
				blockSlot,
				err,
			)
		}
	}

	// Look up the epoch for this block's slot from the epoch cache.
	// This is an epoch-aware lookup that searches through all known
	// epochs rather than only the current one, ensuring that blocks
	// at epoch boundaries are verified against the correct nonce.
	epoch, err := ls.epochForSlot(blockSlot)
	if err != nil {
		if !allowEpochCacheAdvance {
			return models.Epoch{}, fmt.Errorf(
				"%w: no cached epoch data for slot %d: %w",
				errHeaderVerificationDeferred,
				blockSlot,
				err,
			)
		}
		// Epoch cache doesn't cover this slot yet. Blockfetch can
		// deliver blocks past the epoch boundary before the ledger
		// processing goroutine runs the full epoch rollover. Eagerly
		// compute the next epoch(s) so verification can proceed.
		epoch, err = ls.ensureEpochForSlot(ctx, blockSlot)
		if err != nil {
			if IsHeaderVerificationContextTransient(err) {
				return models.Epoch{}, err
			}
			if errors.Is(err, errEpochCacheForecastBoundary) {
				return models.Epoch{}, fmt.Errorf(
					"%w: block header verification deferred at hard-fork "+
						"boundary for slot %d: %w",
					errHeaderVerificationDeferred,
					blockSlot,
					err,
				)
			}
			return models.Epoch{}, fmt.Errorf(
				"block header verification rejected: no epoch data for slot %d: %w",
				blockSlot,
				err,
			)
		}
	}

	// Reject blocks for which we have epoch data but no nonce.
	// A missing nonce means the epoch rollover has not completed
	// or the epoch is too far in the future.
	if len(epoch.Nonce) == 0 {
		return models.Epoch{}, fmt.Errorf(
			"%w: block header verification rejected: "+
				"epoch %d has no nonce for slot %d "+
				"(epoch rollover may not have been processed yet)",
			errEpochNonceUnavailable,
			epoch.EpochId,
			blockSlot,
		)
	}
	return epoch, nil
}

// headerVerificationEpochWithCache pairs the epoch result with the immutable
// cache that produced it. Retry if an epoch rollover publishes a new cache
// during the lookup.
func (ls *LedgerState) headerVerificationEpochWithCache(
	blockSlot uint64,
	resolve func() (models.Epoch, error),
) (models.Epoch, []models.Epoch, error) {
	for range 3 {
		before := ls.loadConsensusSnapshot()
		epoch, err := resolve()
		if err != nil {
			return models.Epoch{}, nil, err
		}
		after := ls.loadConsensusSnapshot()
		if before == after {
			return epoch, after.epochCache, nil
		}
	}
	// Every attempt resolved the epoch; only the snapshot pairing failed, which
	// says nothing about the header.
	return models.Epoch{}, nil, fmt.Errorf(
		"%w during epoch lookup for slot %d",
		errHeaderVerificationContextChanged,
		blockSlot,
	)
}

func (ls *LedgerState) headerVerificationEpochForBlockWithCache(
	ctx context.Context,
	block ledger.Block,
	allowEpochCacheAdvance bool,
) (models.Epoch, []models.Epoch, error) {
	slot := block.SlotNumber()
	epoch, cache, err := ls.headerVerificationEpochWithCache(
		slot, func() (models.Epoch, error) {
			return ls.headerVerificationEpoch(ctx, slot, allowEpochCacheAdvance)
		},
	)
	if err == nil ||
		!errors.Is(err, errHeaderVerificationDeferred) ||
		errors.Is(err, ErrHeaderBeyondForecastHorizon) ||
		(allowEpochCacheAdvance &&
			!errors.Is(err, errEpochCacheForecastBoundary)) {
		return epoch, cache, err
	}
	forecast, forecastCache, ok, forecastErr := ls.forecastNextEpochForAppliedTipChild(
		ctx, block,
	)
	if forecastErr != nil || !ok {
		return epoch, cache, err
	}
	return forecast, forecastCache, nil
}

// forecastNextEpochForAppliedTipChild returns an immutable one-epoch forecast
// only for a direct child of the applied tip. That restriction makes the
// applied ledger state authoritative for the candidate's parent while avoiding
// shared epoch-cache mutation during chain-selection verification.
func (ls *LedgerState) forecastNextEpochForAppliedTipChild(
	ctx context.Context,
	block ledger.Block,
) (models.Epoch, []models.Epoch, bool, error) {
	consensus, tip := ls.loadConsensusAndTipSnapshots()
	if consensus == nil || tip == nil ||
		consensus.generation != tip.generation ||
		tip.currentTip.BlockNumber == ^uint64(0) ||
		block.BlockNumber() != tip.currentTip.BlockNumber+1 ||
		!bytes.Equal(block.PrevHash().Bytes(), tip.currentTip.Point.Hash) ||
		block.SlotNumber() <= tip.currentTip.Point.Slot ||
		len(consensus.epochCache) == 0 {
		return models.Epoch{}, nil, false, nil
	}
	cache := consensus.epochCache
	last := cache[len(cache)-1]
	tipEpoch, err := epochForSlotInCache(cache, tip.currentTip.Point.Slot)
	if err != nil {
		return models.Epoch{}, nil, false, err
	}
	if tipEpoch.EpochId != last.EpochId ||
		last.EraId != consensus.currentEra.Id {
		return models.Epoch{}, nil, false, nil
	}
	if last.LengthInSlots == 0 {
		return models.Epoch{}, nil, false, nil
	}
	start := last.StartSlot + uint64(last.LengthInSlots)
	targetEpochID := last.EpochId + 1
	if start < last.StartSlot || block.SlotNumber() < start {
		return models.Epoch{}, nil, false, nil
	}
	targetEraID, boundary := ls.forecastBoundaryEra(
		last.EraId, targetEpochID, consensus.transitionInfo,
	)
	if boundary {
		if uint(block.Era().Id) != targetEraID {
			return models.Epoch{}, nil, false, nil
		}
	} else {
		targetEraID = last.EraId
	}
	var (
		slotLength  uint
		epochLength uint
	)
	if boundary {
		targetEra, ok := ls.eraById(targetEraID)
		if !ok || targetEra == nil || targetEra.EpochLengthFunc == nil {
			return models.Epoch{}, nil, false, fmt.Errorf(
				"cannot forecast epoch %d: era %d parameters are unavailable",
				targetEpochID,
				targetEraID,
			)
		}
		var err error
		slotLength, epochLength, err = targetEra.EpochLengthFunc(
			ls.config.CardanoNodeConfig,
		)
		if err != nil {
			return models.Epoch{}, nil, false, fmt.Errorf(
				"forecast epoch %d era %d parameters: %w",
				targetEpochID,
				targetEraID,
				err,
			)
		}
	} else {
		slotLength = last.SlotLength
		epochLength = last.LengthInSlots
	}
	if epochLength == 0 || slotLength == 0 ||
		block.SlotNumber()-start >= uint64(epochLength) {
		return models.Epoch{}, nil, false, nil
	}
	if !boundary {
		if err := ls.validateEpochCacheForecast(
			last, consensus.currentEra.Id, consensus.transitionInfo,
		); err != nil {
			return models.Epoch{}, nil, false, err
		}
	}
	nonce, evolving, candidate, lab, err := ls.computeEpochNonceForSlot(
		ctx, start, last,
	)
	if err != nil {
		return models.Epoch{}, nil, false, err
	}
	next := models.Epoch{
		EpochId:             targetEpochID,
		StartSlot:           start,
		LengthInSlots:       epochLength,
		SlotLength:          slotLength,
		EraId:               targetEraID,
		Nonce:               nonce,
		EvolvingNonce:       evolving,
		CandidateNonce:      candidate,
		LastEpochBlockNonce: lab,
	}
	forecastCache := make([]models.Epoch, len(cache)+1)
	copy(forecastCache, cache)
	forecastCache[len(cache)] = next
	epoch, err := epochForSlotInCache(forecastCache, block.SlotNumber())
	if err != nil {
		return models.Epoch{}, nil, false, err
	}
	return epoch, forecastCache, true, nil
}

// forecastBoundaryEra returns the era that owns targetEpochID when the
// boundary is already fixed by the configured epoch trigger or a published
// hard-fork transition. It does not infer version-triggered transitions from
// an unconfirmed protocol-parameter vote.
func (ls *LedgerState) forecastBoundaryEra(
	sourceEraID uint,
	targetEpochID uint64,
	transition hardfork.TransitionInfo,
) (uint, bool) {
	shape := ls.eraShape()
	eraID := sourceEraID
	for {
		entry, ok := shape.EraForID(eraID)
		if !ok {
			return sourceEraID, false
		}
		// A configured epoch trigger is authoritative over the published
		// transition, as in validateEpochCacheForecast and the rollover, so a
		// disagreeing TransitionKnown must not move the forecast early.
		atEpoch := entry.NextEraTrigger.Kind == hardfork.TriggerAtEpoch
		boundary := atEpoch && entry.NextEraTrigger.Epoch <= targetEpochID
		if !atEpoch && eraID == sourceEraID &&
			transition.State == hardfork.TransitionKnown &&
			transition.KnownEpoch <= targetEpochID {
			boundary = true
		}
		if !boundary {
			return eraID, eraID != sourceEraID
		}
		nextEraID := eraID + 1
		if _, ok := ls.eraById(nextEraID); !ok {
			return sourceEraID, false
		}
		eraID = nextEraID
	}
}

func (ls *LedgerState) verifyBlockHeaderStateWithCache(
	ctx context.Context,
	block ledger.Block,
	epochId uint64,
	epochCache []models.Epoch,
	allowStateDefer bool,
) error {
	if nodeconsensus.IsTachys(ls.config.Consensus) {
		// A cache without the epoch leaves the nonce nil, which the Tachys
		// authorization defers on rather than falling back to Praos.
		var epochNonce []byte
		for _, epoch := range epochCache {
			if epoch.EpochId == epochId {
				epochNonce = epoch.Nonce
				break
			}
		}
		return ls.verifyTachysHeaderStateWithCache(
			ctx,
			block,
			epochId,
			epochCache,
			allowStateDefer,
			epochNonce,
			headerLedgerView{},
		)
	}
	return ls.verifyBlockHeaderStateInView(
		ctx,
		block,
		epochId,
		epochCache,
		allowStateDefer,
		headerLedgerView{},
	)
}

func (ls *LedgerState) verifyBlockHeaderStateInView(
	ctx context.Context,
	block ledger.Block,
	epochId uint64,
	epochCache []models.Epoch,
	allowStateDefer bool,
	view headerLedgerView,
) error {
	return ls.verifyBlockHeaderStateWithAuthorization(
		ctx,
		block,
		epochId,
		epochCache,
		allowStateDefer,
		view,
		func(
			ctx context.Context,
			block ledger.Block,
			epochID uint64,
			_ []models.Epoch,
			snap electingSnapshot,
		) error {
			return ls.verifyBlockLeaderEligibilityFromSnapshot(
				ctx,
				block,
				epochID,
				snap,
			)
		},
	)
}

// verifySelectedBlockHeaderStateWithCache applies the selected provider's
// authorization to a fork header whose fork-relative nonce was already
// derived, reading its ledger-view inputs as of the fork's intersection.
// Calling the ordinary provider entry point here would derive the nonce again
// from the local chain and authorize the wrong fork context.
func (ls *LedgerState) verifySelectedBlockHeaderStateWithCache(
	ctx context.Context,
	block ledger.Block,
	epochID uint64,
	epochCache []models.Epoch,
	epochNonce []byte,
	intersection ocommon.Point,
) error {
	view := forkLedgerView(intersection)
	if nodeconsensus.IsTachys(ls.config.Consensus) {
		return ls.verifyTachysHeaderStateWithCache(
			ctx,
			block,
			epochID,
			epochCache,
			true,
			epochNonce,
			view,
		)
	}
	return ls.verifyBlockHeaderStateInView(
		ctx,
		block,
		epochID,
		epochCache,
		true,
		view,
	)
}

type leaderAuthorizationFunc func(
	context.Context,
	ledger.Block,
	uint64,
	[]models.Epoch,
	electingSnapshot,
) error

func (ls *LedgerState) verifyBlockHeaderStateWithAuthorization(
	ctx context.Context,
	block ledger.Block,
	epochId uint64,
	epochCache []models.Epoch,
	allowStateDefer bool,
	view headerLedgerView,
	authorize leaderAuthorizationFunc,
) error {
	// Every check below reads ledger-view state, which is the fork's own
	// only inside the forecast horizon of its intersection. In particular a
	// genesis delegation takes effect a stability window after its slot, so
	// within the horizon none that the selected chain certified after the
	// intersection is in force.
	if err := ls.checkForecastHorizon(block, view); err != nil {
		return err
	}
	//nolint:contextcheck // the fork parameter forecast runs without a request context
	if err := ls.verifyHeaderSizeLimits(
		block, epochId, epochCache, allowStateDefer, view,
	); err != nil {
		return err
	}
	//nolint:contextcheck // the overlay fallback forecasts parameters without a request context
	if handled, err := ls.verifyGenesisDelegateHeaderWithEpochCache(
		block,
		allowStateDefer,
		epochCache,
	); handled || err != nil {
		return err
	}

	// The VRF-key cutoff and the leader stake both come from the snapshot
	// that elects the producer, so it is read once for the two checks below.
	snap := ls.resolveElectingSnapshotForBlock(block, epochId, epochCache)
	snap.view = view

	// Bind the header's VRF key to the pool's on-chain registered VRF key.
	// The crypto path above verifies the VRF proof only against the key carried
	// in the header (SkipStakePoolValidation skips gouroboros' registered-key
	// check), so without this an attacker can grind VRF keys to win slots.
	if err := ls.verifyRegisteredVrfKeyFromSnapshot(
		ctx, block, epochCache, snap,
	); err != nil {
		// ErrPoolNotFound comes from the pool table, live or as of a fork's
		// intersection, so it says nothing about the electing snapshot on
		// its own. A pruned snapshot cannot
		// be evaluated, so the miss carries the same pruned sentinel the
		// leader-stake check uses and chain selection defers it. A snapshot
		// that has no row for the pool and still holds other pools is an
		// authoritative absence, whatever the apply cursor. An empty
		// snapshot, or a row whose registration cannot be resolved, can
		// still be filled in.
		if errors.Is(err, models.ErrPoolNotFound) &&
			ls.poolMissingFromPrunedSnapshot(snap) {
			err = fmt.Errorf(
				"%w: %w: epoch %d %s snapshot: %w",
				errLeaderStakeSnapshotUnavailable,
				errPoolSnapshotPruned,
				snap.epoch,
				snap.kind,
				err,
			)
		}
		poolAbsentFromSnapshot := errors.Is(err, models.ErrPoolNotFound) &&
			ls.poolAbsentFromPopulatedSnapshot(snap)
		if allowStateDefer &&
			!poolAbsentFromSnapshot &&
			(errors.Is(err, models.ErrPoolNotFound) ||
				errors.Is(err, errVrfKeyRegistrationHistoryUnavailable)) &&
			ls.ledgerTipBehindSlot(block.SlotNumber()) {
			return fmt.Errorf(
				"%w: registered VRF key state for slot %d is ahead of the ledger apply cursor: %w",
				errHeaderVerificationDeferred,
				block.SlotNumber(),
				err,
			)
		}
		return err
	}

	if err := authorize(ctx, block, epochId, epochCache, snap); err != nil {
		// Scope the deferral to the RECOVERABLE case only
		// (consensus-sensitive). A leader-stake snapshot reported
		// unavailable (errLeaderStakeSnapshotUnavailable) means the epoch's
		// distribution is missing/empty, which is only *recoverable* while the
		// apply cursor is still behind this slot: the mark snapshot for the
		// slot has not been computed yet and will exist once apply catches up,
		// so defer. Once the cursor has caught up, a still-empty distribution
		// is a genuine, permanent gap for that epoch -- a producer whose
		// eligibility can never be established -- and MUST stay a hard
		// rejection, exactly as it always was: deferring it forever would
		// either adopt a block whose leader eligibility is never checked or
		// loop. The retention pin is what makes the recoverable case
		// actually resolve: it retains the mark snapshot a queued/deferred
		// header needs so that, by the time the cursor reaches the slot, the
		// snapshot is present and this path is not taken. Deferred headers on
		// abandoned forks are released by the retention guard's eviction of
		// entries the cursor has passed (see PrunePoolSnapshotsWithRetentionFloor),
		// not by deferring their headers forever. A pool absent from a
		// *populated* snapshot never carries this sentinel and hard-rejects.
		if allowStateDefer &&
			errors.Is(err, errLeaderStakeSnapshotUnavailable) &&
			ls.ledgerTipBehindSlot(block.SlotNumber()) {
			return fmt.Errorf(
				"%w: leader stake snapshot state for slot %d is ahead of the ledger apply cursor: %w",
				errHeaderVerificationDeferred,
				block.SlotNumber(),
				err,
			)
		}
		return err
	}
	return nil
}

// poolMissingFromPrunedSnapshot reports whether the electing snapshot was
// read successfully, has no row for the producer, and lies below the
// retention window, so the missing row says nothing about the pool.
func (ls *LedgerState) poolMissingFromPrunedSnapshot(
	snap electingSnapshot,
) bool {
	return snap.selErr == nil && snap.rowErr == nil && snap.row == nil &&
		ls.poolSnapshotPruned(snap.epoch, snap.kind)
}

// poolAbsentFromPopulatedSnapshot reports whether the electing snapshot was
// read successfully, is not pruned, holds stake, and has no row for the
// producer. Any failed read reports false, which keeps the header deferrable.
// The pruned check comes first because a ready mark epoch summary survives
// pruning and would otherwise report the deleted rows' stake.
func (ls *LedgerState) poolAbsentFromPopulatedSnapshot(
	snap electingSnapshot,
) bool {
	if snap.selErr != nil || snap.rowErr != nil || snap.row != nil {
		return false
	}
	if ls.poolSnapshotPruned(snap.epoch, snap.kind) {
		return false
	}
	total, err := ls.ledgerDB().GetTotalActiveStake(
		snap.epoch,
		snap.kind,
		nil,
	)
	return err == nil && total > 0
}

// verifyHeaderSizeLimits rejects a Shelley-and-later header that declares a
// body larger than maxBlockBodySize or whose own encoding exceeds
// maxBlockHeaderSize, as the reference envelope checks do before a body is
// requested. The limits come from the applied ledger's parameters, which are
// authoritative only for the epoch the ledger tip is in; a header from a later
// epoch may be governed by parameters that change at the boundary, so it
// defers when the caller allows it. A fork header can also come from an epoch
// before the tip's, so it is held to its own epoch's parameters rather than
// to parameters the selected chain enacted after the fork diverged. Byron
// sizes are checked on the full block.
func (ls *LedgerState) verifyHeaderSizeLimits(
	block ledger.Block,
	epochId uint64,
	epochCache []models.Epoch,
	allowStateDefer bool,
	view headerLedgerView,
) error {
	if block.Era().Id == byron.EraIdByron {
		return nil
	}
	pparams := ls.GetCurrentPParams()
	if view.fork {
		// The epoch comes from the caller's captured cache, the same view
		// the settled check below reads, so a publication racing this call
		// cannot select another epoch's limits.
		if epoch, ok := epochByIDInCache(epochCache, epochId); ok {
			pparams = ls.genesisOverlayProtocolParamsForBlockInEpoch(
				block, epoch,
			)
		} else {
			pparams = ls.genesisOverlayProtocolParamsForBlock(block)
		}
	}
	limits, ok := protocolBlockLimits(pparams)
	if !ok || limits.maxBodySize == 0 || limits.maxHeaderSize == 0 {
		// Parameters not loaded yet; a real limit is never zero. A fork
		// header's own epoch parameters can be unresolvable while the
		// current ones are loaded, as when a forecast fails, and passing it
		// would skip a check its epoch's limits could still fail.
		if view.fork && allowStateDefer &&
			hasBlockSizeLimits(ls.GetCurrentPParams()) {
			return fmt.Errorf(
				"%w: block size limits for slot %d are not resolvable yet",
				errHeaderVerificationDeferred,
				block.SlotNumber(),
			)
		}
		return nil
	}
	err := limits.checkHeaderSize(block.Header())
	if err == nil {
		err = limits.checkBodySize(block.BlockBodySize())
	}
	if err == nil {
		return nil
	}
	tipEpoch, tipErr := epochForSlotInCache(
		epochCache,
		ls.loadTipSnapshot().currentTip.Point.Slot,
	)
	// A fork header from an epoch before the tip's was checked against its
	// own epoch's persisted parameters, which no later boundary changes.
	settled := view.fork && tipErr == nil && epochId < tipEpoch.EpochId
	if allowStateDefer && !settled &&
		(tipErr != nil || tipEpoch.EpochId != epochId) {
		return fmt.Errorf(
			"%w: block size limits for slot %d may change before the ledger apply cursor reaches it: %w",
			errHeaderVerificationDeferred,
			block.SlotNumber(),
			err,
		)
	}
	return err
}

// hasBlockSizeLimits reports whether pparams carry block size limits; a real
// limit is never zero.
func hasBlockSizeLimits(pparams lcommon.ProtocolParameters) bool {
	limits, ok := protocolBlockLimits(pparams)
	return ok && limits.maxBodySize != 0 && limits.maxHeaderSize != 0
}

func (ls *LedgerState) verifyGenesisDelegateHeaderWithEpochCache(
	block ledger.Block,
	allowStateDefer bool,
	epochCache []models.Epoch,
) (bool, error) {
	if block.Era().Id == byron.EraIdByron {
		return false, nil
	}
	if ls.config.CardanoNodeConfig == nil {
		return false, nil
	}
	shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if shelleyGenesis == nil || len(shelleyGenesis.GenDelegs) == 0 {
		return false, nil
	}
	// The overlay decision uses protocol parameters for the block's epoch.
	// Blockfetch can verify a header ahead of ledger apply, while the
	// in-memory parameters still describe the previous epoch. Defer any
	// state-dependent overlay decision until the rollover has installed the
	// target epoch's parameters. Stale parameters can otherwise classify a
	// future slot as having no overlay.
	if allowStateDefer && ls.ledgerTipBehindSlot(block.SlotNumber()) &&
		!ls.hasAuthoritativeGenesisOverlayState(block, epochCache) {
		return true, fmt.Errorf(
			"%w: genesis overlay state for slot %d is not yet authoritative",
			errHeaderVerificationDeferred,
			block.SlotNumber(),
		)
	}
	genesisDeleg, status, err := ls.genesisOverlayDelegationForBlockWithEpochCache(
		block,
		shelleyGenesis,
		epochCache,
	)
	if err != nil {
		return true, err
	}
	if status == genesisOverlayNone {
		return false, nil
	}
	if status == genesisOverlayNonActive {
		return true, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"slot is reserved for the genesis overlay schedule but not active",
			block.SlotNumber(),
		)
	}

	issuerHash := issuer.PoolKeyHash(block)
	if !bytes.Equal(issuerHash.Bytes(), genesisDeleg.delegateHash) {
		return true, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"genesis overlay slot assigned to delegate %x, got issuer %x",
			block.SlotNumber(),
			genesisDeleg.delegateHash,
			issuerHash.Bytes(),
		)
	}

	vrfKey, ok, err := headerVrfKeyFromBodyCbor(block.Header())
	if err != nil {
		return true, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"extract genesis delegate VRF key: %w",
			block.SlotNumber(),
			err,
		)
	}
	if !ok || len(vrfKey) == 0 {
		return true, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"genesis delegate VRF key unavailable",
			block.SlotNumber(),
		)
	}
	headerVrfKeyHash := lcommon.Blake2b256Hash(vrfKey)
	if !bytes.Equal(headerVrfKeyHash.Bytes(), genesisDeleg.vrfHash) {
		return true, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"genesis delegate %s VRF key does not match genesis VRF key "+
				"(header %x, genesis %x)",
			block.SlotNumber(),
			hex.EncodeToString(issuerHash.Bytes()),
			headerVrfKeyHash.Bytes(),
			genesisDeleg.vrfHash,
		)
	}
	return true, nil
}

func (ls *LedgerState) hasAuthoritativeGenesisOverlayState(
	block ledger.Block,
	epochCache []models.Epoch,
) bool {
	consensus := ls.loadConsensusSnapshot()
	tip := ls.loadTipSnapshot()
	if consensus == nil || tip == nil ||
		consensus.generation != tip.generation {
		return false
	}
	blockEpoch, err := epochForSlotInCache(epochCache, block.SlotNumber())
	if err != nil {
		return false
	}
	tipEpoch, err := epochForSlotInCache(
		consensus.epochCache,
		tip.currentTip.Point.Slot,
	)
	if err != nil {
		return false
	}
	paramsEra := blockEpoch.EraId
	if uint(block.Era().Id) < paramsEra {
		paramsEra = uint(block.Era().Id)
	}
	sameEpoch := blockEpoch.EpochId == tipEpoch.EpochId
	nextSameEraEpoch := blockEpoch.EpochId == tipEpoch.EpochId+1 &&
		blockEpoch.EraId == tipEpoch.EraId &&
		uint(block.Era().Id) == tipEpoch.EraId &&
		ls.isDirectChildOfAppliedTip(block)
	return (sameEpoch || nextSameEraEpoch) &&
		blockEpoch.EpochId >= consensus.currentEpoch.EpochId &&
		paramsEra == consensus.currentEpoch.EraId &&
		ls.genesisOverlayProtocolParamsForBlock(block) != nil
}

func (ls *LedgerState) isDirectChildOfAppliedTip(block ledger.Block) bool {
	tip := ls.loadTipSnapshot()
	return tip != nil && tip.currentTip.BlockNumber != ^uint64(0) &&
		block.BlockNumber() == tip.currentTip.BlockNumber+1 &&
		bytes.Equal(block.PrevHash().Bytes(), tip.currentTip.Point.Hash)
}

// genesisOverlayDelegationForBlockWithEpochCache uses the overlay parameters
// of the era that encoded the block. At a hard-fork boundary, the epoch cache
// may describe the successor era while the block's leader was selected under
// the predecessor-era parameters.
func (ls *LedgerState) genesisOverlayDelegationForBlockWithEpochCache(
	block ledger.Block,
	shelleyGenesis *shelley.ShelleyGenesis,
	epochCache []models.Epoch,
) (genesisDelegation, genesisOverlaySlotStatus, error) {
	pparams := ls.genesisOverlayProtocolParamsForBlock(block)
	if pparams == nil {
		// Unresolvable overlay parameters are a local state gap, not a peer
		// fault: the snapshot's current pparams, the persisted pparams row
		// for the block's epoch, and the era forecast behind
		// ProtocolParamsForSlot can each be unavailable while the applied
		// ledger catches up. ouroboros/chainsync.go routes every
		// non-deferred header error to ConnectionRecycleRequestedEvent, so
		// rejecting here drops the honest peer that served the header.
		// Classify it as deferred, the same way this file already classifies
		// an unbuildable forecast and an unresolvable consensus mode, so the
		// header is re-verified in order once the parameters resolve.
		return genesisDelegation{}, genesisOverlayNone, fmt.Errorf(
			"%w: block header verification deferred at slot %d: "+
				"protocol parameters unavailable for genesis overlay",
			errHeaderVerificationDeferred,
			block.SlotNumber(),
		)
	}
	return ls.genesisOverlayDelegationForSlotWithParamsAndEpochCache(
		block.SlotNumber(),
		shelleyGenesis,
		pparams,
		epochCache,
	)
}

func (ls *LedgerState) genesisOverlayDelegationForSlotWithParamsAndEpochCache(
	slot uint64,
	shelleyGenesis *shelley.ShelleyGenesis,
	pparams lcommon.ProtocolParameters,
	epochCache []models.Epoch,
) (genesisDelegation, genesisOverlaySlotStatus, error) {
	genesisDelegs, err := parseShelleyGenesisDelegations(shelleyGenesis)
	if err != nil {
		return genesisDelegation{}, genesisOverlayNone, fmt.Errorf(
			"%w: block header verification at slot %d: %w",
			errHeaderLocalConfiguration,
			slot,
			err,
		)
	}
	if len(genesisDelegs) == 0 {
		return genesisDelegation{}, genesisOverlayNone, nil
	}

	epoch, err := epochForSlotInCache(epochCache, slot)
	if err != nil {
		return genesisDelegation{}, genesisOverlayNone, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"resolve epoch for genesis overlay schedule: %w",
			slot,
			err,
		)
	}
	if epoch.LengthInSlots == 0 || slot < epoch.StartSlot {
		return genesisDelegation{}, genesisOverlayNone, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"invalid epoch data for genesis overlay schedule",
			slot,
		)
	}

	decentralization := epochengine.DecentralizationParam(pparams)
	overlayIndex, status := classifyGenesisOverlaySlot(
		slot-epoch.StartSlot,
		decentralization,
		shelleyGenesis.ActiveSlotsCoeff.Rat,
		uint64(len(genesisDelegs)),
	)
	if status != genesisOverlayActive {
		return genesisDelegation{}, status, nil
	}

	genesisDeleg := genesisDelegs[overlayIndex]
	activeDeleg, err := ls.activeGenesisDelegationForSlot(genesisDeleg, slot)
	if err != nil {
		return genesisDelegation{}, genesisOverlayNone, err
	}
	return activeDeleg, genesisOverlayActive, nil
}

func parseShelleyGenesisDelegations(
	shelleyGenesis *shelley.ShelleyGenesis,
) ([]genesisDelegation, error) {
	if shelleyGenesis == nil || len(shelleyGenesis.GenDelegs) == 0 {
		return nil, nil
	}
	ret := make([]genesisDelegation, 0, len(shelleyGenesis.GenDelegs))
	for genesisHashHex, genDeleg := range shelleyGenesis.GenDelegs {
		genesisHash, err := hex.DecodeString(genesisHashHex)
		if err != nil || len(genesisHash) != lcommon.Blake2b224Size {
			return nil, fmt.Errorf(
				"invalid genesis key hash %q",
				genesisHashHex,
			)
		}
		delegateHashHex := genDeleg["delegate"]
		delegateHash, err := hex.DecodeString(delegateHashHex)
		if err != nil || len(delegateHash) != lcommon.Blake2b224Size {
			return nil, fmt.Errorf(
				"invalid genesis delegate hash %q",
				delegateHashHex,
			)
		}
		vrfHashHex := genDeleg["vrf"]
		vrfHash, err := hex.DecodeString(vrfHashHex)
		if err != nil || len(vrfHash) != lcommon.Blake2b256Size {
			return nil, fmt.Errorf(
				"invalid genesis delegate VRF key hash %q",
				vrfHashHex,
			)
		}
		ret = append(ret, genesisDelegation{
			genesisHash:  genesisHash,
			delegateHash: delegateHash,
			vrfHash:      vrfHash,
		})
	}
	slices.SortFunc(ret, func(a, b genesisDelegation) int {
		return bytes.Compare(a.genesisHash, b.genesisHash)
	})
	return ret, nil
}

// genesisDelegationWindow is the delay between a genesis key delegation
// certificate's slot and the slot it takes effect: the Shelley stability
// window, which every Shelley-family era takes from Shelley genesis.
func (ls *LedgerState) genesisDelegationWindow() (uint64, error) {
	window, err := eras.StabilityWindowForEra(
		ls.config.CardanoNodeConfig,
		eras.ShelleyEraDesc.Id,
	)
	if err != nil {
		return 0, fmt.Errorf("genesis delegation stability window: %w", err)
	}
	return window, nil
}

func (ls *LedgerState) activeGenesisDelegationForSlot(
	initial genesisDelegation,
	slot uint64,
) (genesisDelegation, error) {
	return ls.activeGenesisDelegationForSlotWithTxn(initial, slot, nil)
}

func (ls *LedgerState) activeGenesisDelegationForSlotWithTxn(
	initial genesisDelegation,
	slot uint64,
	txn ledgerdb.Txn,
) (genesisDelegation, error) {
	if ls.db == nil {
		return genesisDelegation{}, errors.New(
			"genesis delegation state has no metadata database",
		)
	}
	window, err := ls.genesisDelegationWindow()
	if err != nil {
		return genesisDelegation{}, err
	}
	row, err := ls.ledgerDB().GetGenesisDelegationForSlot(
		initial.genesisHash,
		slot,
		window,
		txn,
	)
	if err != nil {
		return genesisDelegation{}, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"lookup active genesis delegation: %w",
			slot,
			err,
		)
	}
	if row == nil {
		return initial, nil
	}
	if len(row.GenesisDelegateHash) != lcommon.Blake2b224Size ||
		len(row.VrfKeyHash) != lcommon.Blake2b256Size {
		return genesisDelegation{}, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"invalid active genesis delegation for genesis key %x",
			slot,
			initial.genesisHash,
		)
	}
	return genesisDelegation{
		genesisHash:  append([]byte(nil), initial.genesisHash...),
		delegateHash: append([]byte(nil), row.GenesisDelegateHash...),
		vrfHash:      append([]byte(nil), row.VrfKeyHash...),
	}, nil
}

// GenesisDelegateKeyHashesForSlots returns the active Shelley genesis
// delegate keys at each slot. A delegation certificate takes effect a
// stability window after its slot, so when none takes effect after the
// lowest slot and by the highest, one lookup per genesis key serves them all
// rather than one per slot.
func (ls *LedgerState) GenesisDelegateKeyHashesForSlots(
	slots []uint64,
) (map[uint64][]lcommon.Blake2b224, error) {
	ret := make(map[uint64][]lcommon.Blake2b224, len(slots))
	if len(slots) == 0 {
		return ret, nil
	}
	lo, hi := slices.Min(slots), slices.Max(slots)
	stable := lo == hi
	if !stable {
		if ls.db == nil {
			return nil, errors.New(
				"genesis delegation state has no metadata database",
			)
		}
		window, err := ls.genesisDelegationWindow()
		if err != nil {
			return nil, err
		}
		// Certificates from lo-window+1 through hi-window take effect
		// in (lo, hi].
		stable = hi < window
		if !stable {
			from := uint64(0)
			if lo >= window {
				from = lo - window + 1
			}
			upto := hi - window
			stable = upto < from
			if !stable {
				changes, err := ls.ledgerDB().GetGenesisDelegationsInSlotRange(
					from,
					upto,
					nil,
				)
				if err != nil {
					return nil, fmt.Errorf(
						"get genesis delegations in slots %d-%d: %w",
						from,
						upto,
						err,
					)
				}
				stable = len(changes) == 0
			}
		}
	}
	if stable {
		delegates, err := ls.genesisDelegateKeyHashes(lo, nil)
		if err != nil {
			return nil, err
		}
		for _, slot := range slots {
			ret[slot] = delegates
		}
		return ret, nil
	}
	for _, slot := range slots {
		if _, ok := ret[slot]; ok {
			continue
		}
		delegates, err := ls.genesisDelegateKeyHashes(slot, nil)
		if err != nil {
			return nil, err
		}
		ret[slot] = delegates
	}
	return ret, nil
}

// GenesisDelegateKeyHashes returns the active Shelley genesis delegate keys
// used by the classic PPUP and MIR rules at slot.
func (ls *LedgerState) GenesisDelegateKeyHashes(
	slot uint64,
) ([]lcommon.Blake2b224, error) {
	return ls.genesisDelegateKeyHashes(slot, nil)
}

func (ls *LedgerState) genesisDelegateKeyHashes(
	slot uint64,
	txn ledgerdb.Txn,
) ([]lcommon.Blake2b224, error) {
	if ls.config.CardanoNodeConfig == nil {
		return nil, errors.New("unable to get cardano node config")
	}
	genesis, err := parseShelleyGenesisDelegations(
		ls.config.CardanoNodeConfig.ShelleyGenesis(),
	)
	if err != nil {
		return nil, err
	}
	delegates := make(map[lcommon.Blake2b224]struct{}, len(genesis))
	for _, initial := range genesis {
		active, err := ls.activeGenesisDelegationForSlotWithTxn(
			initial,
			slot,
			txn,
		)
		if err != nil {
			return nil, err
		}
		var delegate lcommon.Blake2b224
		copy(delegate[:], active.delegateHash)
		delegates[delegate] = struct{}{}
	}
	ret := make([]lcommon.Blake2b224, 0, len(delegates))
	for delegate := range delegates {
		ret = append(ret, delegate)
	}
	slices.SortFunc(ret, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	return ret, nil
}

// genesisDelegPair is a genesis delegate's cold key hash and VRF key hash.
type genesisDelegPair struct {
	Delegate lcommon.Blake2b224
	Vrf      lcommon.Blake2b256
}

// futureGenesisDelegKey identifies a pending genesis delegation by the slot it
// activates at and the genesis key it replaces the delegate of. A later
// certificate for the same key at the same slot replaces the earlier one.
type futureGenesisDelegKey struct {
	Slot    uint64
	Genesis lcommon.Blake2b224
}

// genesisDelegationSnapshot is the slice of the ledger's DELEG state that the
// genesis key delegation predicates read: dsGenDelegs and dsFutureGenDelegs.
type genesisDelegationSnapshot struct {
	// Current maps every genesis key to the delegate in force at the slot.
	Current map[lcommon.Blake2b224]genesisDelegPair
	// Future holds the delegations certified but not yet in force.
	Future map[futureGenesisDelegKey]genesisDelegPair
	// StabilityWindow is the delay between a certificate's slot and the slot
	// its delegation takes effect.
	StabilityWindow uint64
}

// genesisDelegState returns the genesis delegations in force at slot and those
// certified but still inside the stability window, the state the reference's
// DELEG rule validates genesis key delegation certificates against.
func (ls *LedgerState) genesisDelegState(
	slot uint64,
	txn ledgerdb.Txn,
) (genesisDelegationSnapshot, error) {
	var ret genesisDelegationSnapshot
	if ls.config.CardanoNodeConfig == nil {
		return ret, errors.New("unable to get cardano node config")
	}
	genesis, err := parseShelleyGenesisDelegations(
		ls.config.CardanoNodeConfig.ShelleyGenesis(),
	)
	if err != nil {
		return ret, err
	}
	ret.StabilityWindow, err = ls.genesisDelegationWindow()
	if err != nil {
		return ret, err
	}
	ret.Current = make(
		map[lcommon.Blake2b224]genesisDelegPair,
		len(genesis),
	)
	for _, initial := range genesis {
		active, err := ls.activeGenesisDelegationForSlotWithTxn(
			initial,
			slot,
			txn,
		)
		if err != nil {
			return ret, err
		}
		genesisKey := lcommon.NewBlake2b224(initial.genesisHash)
		ret.Current[genesisKey] = genesisDelegPair{
			Delegate: lcommon.NewBlake2b224(active.delegateHash),
			Vrf:      lcommon.NewBlake2b256(active.vrfHash),
		}
	}
	// A certificate takes effect at its slot plus the window, so the pending
	// ones are those certified in the last window slots that have not yet
	// reached it.
	fromSlot := uint64(0)
	if slot >= ret.StabilityWindow {
		fromSlot = slot - ret.StabilityWindow + 1
	}
	pending, err := ls.ledgerDB().GetGenesisDelegationsInSlotRange(
		fromSlot,
		slot,
		txn,
	)
	if err != nil {
		return ret, fmt.Errorf("get pending genesis delegations: %w", err)
	}
	ret.Future = make(
		map[futureGenesisDelegKey]genesisDelegPair,
		len(pending),
	)
	for _, row := range pending {
		if len(row.GenesisHash) != lcommon.Blake2b224Size ||
			len(row.GenesisDelegateHash) != lcommon.Blake2b224Size ||
			len(row.VrfKeyHash) != lcommon.Blake2b256Size {
			return ret, fmt.Errorf(
				"invalid pending genesis delegation for genesis key %x",
				row.GenesisHash,
			)
		}
		ret.Future[futureGenesisDelegKey{
			Slot:    row.AddedSlot + ret.StabilityWindow,
			Genesis: lcommon.NewBlake2b224(row.GenesisHash),
		}] = genesisDelegPair{
			Delegate: lcommon.NewBlake2b224(row.GenesisDelegateHash),
			Vrf:      lcommon.NewBlake2b256(row.VrfKeyHash),
		}
	}
	return ret, nil
}

// GenesisDelegateForGenesisKey resolves the active delegate for a Shelley
// genesis key at slot.
func (ls *LedgerState) GenesisDelegateForGenesisKey(
	genesisKeyHash lcommon.Blake2b224,
	slot uint64,
) (lcommon.Blake2b224, bool, error) {
	return ls.genesisDelegateForGenesisKey(genesisKeyHash, slot, nil)
}

func (ls *LedgerState) genesisDelegateForGenesisKey(
	genesisKeyHash lcommon.Blake2b224,
	slot uint64,
	txn ledgerdb.Txn,
) (lcommon.Blake2b224, bool, error) {
	if ls.config.CardanoNodeConfig == nil {
		return lcommon.Blake2b224{}, false, errors.New(
			"unable to get cardano node config",
		)
	}
	genesis, err := parseShelleyGenesisDelegations(
		ls.config.CardanoNodeConfig.ShelleyGenesis(),
	)
	if err != nil {
		return lcommon.Blake2b224{}, false, err
	}
	for _, initial := range genesis {
		if !bytes.Equal(initial.genesisHash, genesisKeyHash[:]) {
			continue
		}
		active, err := ls.activeGenesisDelegationForSlotWithTxn(
			initial,
			slot,
			txn,
		)
		if err != nil {
			return lcommon.Blake2b224{}, false, err
		}
		var delegate lcommon.Blake2b224
		copy(delegate[:], active.delegateHash)
		return delegate, true, nil
	}
	return lcommon.Blake2b224{}, false, nil
}

// GenesisUpdateQuorum returns the quorum configured by Shelley genesis.
func (ls *LedgerState) GenesisUpdateQuorum() (uint, error) {
	if ls.config.CardanoNodeConfig == nil {
		return 0, errors.New("unable to get cardano node config")
	}
	genesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if genesis == nil {
		return 0, errors.New("unable to get shelley genesis")
	}
	return uint(genesis.UpdateQuorum), nil
}

// ProtocolParameterUpdateWindow returns the current epoch and the first slot
// where proposals target the following epoch.
func (ls *LedgerState) ProtocolParameterUpdateWindow(
	slot uint64,
) (uint64, uint64, error) {
	epoch, err := ls.epochForSlot(slot)
	if err != nil {
		return 0, 0, err
	}
	if ls.config.CardanoNodeConfig == nil {
		return 0, 0, errors.New("unable to get cardano node config")
	}
	// Every Shelley-family era takes its stability window from Shelley
	// genesis, so the transaction's era does not change the boundary.
	stabilityWindow, err := eras.StabilityWindowForEra(
		ls.config.CardanoNodeConfig,
		eras.ShelleyEraDesc.Id,
	)
	if err != nil {
		return 0, 0, fmt.Errorf("classic PPUP stability window: %w", err)
	}
	epochLength := uint64(epoch.LengthInSlots)
	if epoch.StartSlot > ^uint64(0)-epochLength {
		return 0, 0, errors.New("epoch end slot overflows")
	}
	// The reference point of no return is the next epoch's first slot less
	// twice the stability window, where the window is ceiling(3k/f)
	// (Cardano.Ledger.Slot.getTheSlotOfNoReturn). Doubling the rounded window
	// is not floor(6k/f): the two differ whenever 3k/f is not an integer.
	// When the voting window covers the whole epoch every slot targets the
	// next epoch, which the epoch's first slot expresses.
	if stabilityWindow > (^uint64(0))/2 || 2*stabilityWindow >= epochLength {
		return epoch.EpochId, epoch.StartSlot, nil
	}
	return epoch.EpochId, epoch.StartSlot + epochLength - 2*stabilityWindow, nil
}

func classifyGenesisOverlaySlot(
	relativeSlot uint64,
	decentralization *big.Rat,
	activeSlotsCoeff *big.Rat,
	genesisKeyCount uint64,
) (uint64, genesisOverlaySlotStatus) {
	if decentralization == nil ||
		decentralization.Sign() <= 0 ||
		decentralization.Cmp(big.NewRat(1, 1)) > 0 ||
		activeSlotsCoeff == nil ||
		activeSlotsCoeff.Sign() <= 0 ||
		activeSlotsCoeff.Cmp(big.NewRat(1, 1)) > 0 ||
		genesisKeyCount == 0 {
		return 0, genesisOverlayNone
	}
	position := ceilUint64Rat(relativeSlot, decentralization)
	nextPosition := ceilUint64Rat(relativeSlot+1, decentralization)
	if position >= nextPosition {
		return 0, genesisOverlayNone
	}
	activeSlotCoeffInv := activeSlotCoeffInverse(activeSlotsCoeff)
	if activeSlotCoeffInv == 0 || position%activeSlotCoeffInv != 0 {
		return 0, genesisOverlayNonActive
	}
	return (position / activeSlotCoeffInv) % genesisKeyCount,
		genesisOverlayActive
}

func ceilUint64Rat(v uint64, rat *big.Rat) uint64 {
	numerator := new(big.Int).Mul(
		new(big.Int).SetUint64(v),
		rat.Num(),
	)
	denom := rat.Denom()
	numerator.Add(numerator, new(big.Int).Sub(denom, big.NewInt(1)))
	numerator.Quo(numerator, denom)
	return numerator.Uint64()
}

func activeSlotCoeffInverse(activeSlotsCoeff *big.Rat) uint64 {
	inv := new(big.Int).Quo(
		activeSlotsCoeff.Denom(),
		activeSlotsCoeff.Num(),
	)
	return inv.Uint64()
}

// genesisOverlayProtocolParamsForBlock resolves protocol parameters for the
// block body era rather than only the epoch's current era. A hard-fork
// boundary block may be encoded in the predecessor era while its header
// announces the successor; using the successor-era parameters would disable
// a still-active genesis overlay and incorrectly send the genesis delegate
// through the registered-pool lookup.
func (ls *LedgerState) genesisOverlayProtocolParamsForBlock(
	block ledger.Block,
) lcommon.ProtocolParameters {
	epoch, err := ls.epochForSlot(block.SlotNumber())
	if err != nil {
		return ls.ProtocolParamsForSlot(block.SlotNumber())
	}
	return ls.genesisOverlayProtocolParamsForBlockInEpoch(block, epoch)
}

// genesisOverlayProtocolParamsForBlockInEpoch is
// genesisOverlayProtocolParamsForBlock for a block whose epoch the caller has
// already resolved from its own captured epoch cache.
func (ls *LedgerState) genesisOverlayProtocolParamsForBlockInEpoch(
	block ledger.Block,
	epoch models.Epoch,
) lcommon.ProtocolParameters {
	slot := block.SlotNumber()
	paramsEpoch := epoch.EpochId
	paramsEraID := epoch.EraId
	blockEraID := uint(block.Era().Id)
	if blockEraID < epoch.EraId {
		paramsEraID = blockEraID
	}

	snapshot := ls.loadConsensusSnapshot()
	if paramsEpoch == snapshot.currentEpoch.EpochId &&
		paramsEraID == snapshot.currentEpoch.EraId {
		return snapshot.currentPParams
	}
	if paramsEpoch > snapshot.currentEpoch.EpochId {
		return ls.genesisOverlayProtocolParamsForFutureEpoch(
			snapshot, slot, paramsEpoch, paramsEraID,
		)
	}
	if ls.db != nil {
		era, ok := ls.eraById(paramsEraID)
		if ok && era != nil && era.DecodePParamsFunc != nil {
			if pparams, pparamsErr := ls.loadPersistedProtocolParameters(
				paramsEpoch,
				*era,
				nil,
			); pparamsErr == nil && pparams != nil {
				return pparams
			}
		}
	}
	return ls.ProtocolParamsForSlot(slot)
}

// genesisOverlayProtocolParamsForFutureEpoch resolves overlay parameters for
// an epoch the ledger has not rolled into yet. The published epoch cache can
// describe that epoch before its rollover persists its parameters, and the
// persisted lookup returns the newest row at or before the epoch, which is an
// older epoch's parameters without the update the rollover will enact. Reading
// it misclassified Preview's first epoch-2 slots under epoch 0's d=1. Use a row
// persisted for exactly this epoch when one exists, otherwise forecast.
func (ls *LedgerState) genesisOverlayProtocolParamsForFutureEpoch(
	snapshot *consensusSnapshot,
	slot uint64,
	paramsEpoch uint64,
	paramsEraID uint,
) lcommon.ProtocolParameters {
	if ls.db != nil {
		era, ok := ls.eraById(paramsEraID)
		if ok && era != nil && era.DecodePParamsFunc != nil {
			rows, err := ls.ledgerDB().
				GetPParamsRows(paramsEpoch, paramsEraID, nil)
			if err == nil && len(rows) > 0 && rows[0].Epoch == paramsEpoch {
				if pparams, pparamsErr := ls.loadPersistedProtocolParameters(
					paramsEpoch,
					*era,
					nil,
				); pparamsErr == nil && pparams != nil {
					return pparams
				}
			}
		}
	}
	// A boundary block encoded in the current era is led under that era's
	// parameters with the pending in-era update applied, before any hard-fork
	// translation, which ProtocolParamsForSlot would also apply.
	//
	// NEWEPOCH enacts only for the successor of the ledger epoch label. When
	// an empty epoch left the label behind, the boundary into paramsEpoch
	// enacts nothing and the parameters stay as they were.
	if paramsEpoch == snapshot.currentEpoch.EpochId+1 &&
		paramsEraID == snapshot.currentEra.Id {
		label := ledgerEpochLabelInCache(
			snapshot.currentEpoch.EpochId, snapshot.epochCache,
		)
		if paramsEpoch != label+1 {
			return snapshot.currentPParams
		}
		updated, err := ls.forecastPendingPParamUpdate(
			snapshot.currentEra,
			paramsEpoch,
			snapshot.currentPParams,
		)
		if err != nil {
			return nil
		}
		if updated != nil {
			return updated
		}
		return snapshot.currentPParams
	}
	return ls.ProtocolParamsForSlot(slot)
}

func (ls *LedgerState) ledgerTipBehindSlot(slot uint64) bool {
	return ls.loadTipSnapshot().currentTip.Point.Slot < slot
}

// epochCacheSnapshot returns the published epoch cache, or nil when no
// snapshot has been published.
func (ls *LedgerState) epochCacheSnapshot() []models.Epoch {
	snapshot := ls.loadConsensusSnapshot()
	if snapshot == nil {
		return nil
	}
	return snapshot.epochCache
}

// ledgerEpochLabelInCache returns the ledger epoch label in force at epoch,
// reconstructed from the cache rows up to it. It is epoch itself when the cache
// holds none.
func ledgerEpochLabelInCache(epoch uint64, cache []models.Epoch) uint64 {
	end := 0
	for end < len(cache) && cache[end].EpochId <= epoch {
		end++
	}
	if end == 0 {
		return epoch
	}
	return ledgerEpochFromCache(cache[:end])
}

// leaderStakeSnapshotEpochInCache returns the mark snapshot epoch that elects
// a block in epoch, given the epoch cache that describes the chain the block
// extends. The ledger epoch label is reconstructed from the rows up to epoch,
// so rows persisted for a jump over an empty epoch leave it behind and the
// distribution frozen at the label stays in force.
func leaderStakeSnapshotEpochInCache(
	epoch uint64,
	cache []models.Epoch,
) uint64 {
	if len(cache) == 0 {
		return praos.StakeSnapshotEpoch(epoch)
	}
	end := 0
	for end < len(cache) && cache[end].EpochId <= epoch {
		end++
	}
	if end == 0 {
		return praos.StakeSnapshotEpoch(epoch)
	}
	return praos.LeaderStakeSnapshotEpoch(
		epoch,
		ledgerEpochFromCache(cache[:end]),
	)
}

// LeaderStakeSnapshotEpoch returns the mark snapshot epoch that elects leaders
// for the given epoch against the published epoch cache.
func (ls *LedgerState) LeaderStakeSnapshotEpoch(epoch uint64) uint64 {
	return leaderStakeSnapshotEpochInCache(epoch, ls.epochCacheSnapshot())
}

// leaderStakeSnapshotEpochInTxn is LeaderStakeSnapshotEpoch against the epoch
// rows txn sees. A query reading stake through txn must name the snapshot from
// the same rows: the published cache is replaced by a rollback, so it can
// disagree with a view opened before it.
func (ls *LedgerState) leaderStakeSnapshotEpochInTxn(
	txn ledgerdb.Txn,
	epoch uint64,
) (uint64, error) {
	epochs, err := ls.ledgerDB().GetEpochs(txn)
	if err != nil {
		return 0, err
	}
	return leaderStakeSnapshotEpochInCache(epoch, epochs), nil
}

// verifyBlockLeaderEligibilityFromSnapshot checks the producer against the
// Praos stake-derived leadership threshold for the block's slot. This enforces
// the Cardano Blueprint requirement that header validation confirms
// slot-leader eligibility.
//
// The eligibility condition is:
//
//	vrfLeaderOutput < threshold(sigma, f)
//
// where sigma = poolStake / totalStake and f is the active slot coefficient
// from Shelley genesis.
//
// Stake selection follows the ledger's active pool distribution. For the
// epoch imported from a Mithril snapshot, NewEpochState.pool-distr is used
// directly. Otherwise, the active distribution is the mark snapshot from
// epoch-2, clamped to genesis for early epochs.
//
// TPraos (Shelley/Allegra/Mary/Alonzo) and CPraos (Babbage/Conway) differ in
// how the VRF leader value is derived from the output bytes; ConsensusModeForEpoch
// selects the correct path for the block's era.
//
// The production caller first checks for exact genesis-overlay slots. A block
// that reaches this function from that path is in a Praos slot and must receive
// the pool threshold check, even when overlay slots are enabled elsewhere in
// the same epoch.
//
// Byron blocks are skipped (PBFT). A state that leaves the threshold
// unevaluable -- a zero total active stake, a missing or non-positive active
// slot coefficient, or a post-Mithril mark row reconstructed after its target
// boundary -- is rejected rather than skipped; only an explicit override logs
// it and trusts the block. The snapshot cases carry
// errLeaderStakeSnapshotUnavailable, so header verification running ahead of
// the ledger apply cursor defers instead of rejecting.
func (ls *LedgerState) verifyBlockLeaderEligibilityFromSnapshot(
	ctx context.Context,
	block ledger.Block,
	epochId uint64,
	snap electingSnapshot,
) error {
	if block.Era().Id == byron.EraIdByron {
		return nil
	}

	// Derive pool key hash from the block's issuer verification key.
	poolKeyHash := issuer.PoolKeyHash(block)

	poolStake, totalStake, snapshotEpoch, snapshotType, skipEligibility, err := ls.leaderEligibilityStakeFromSnapshot(
		block,
		epochId,
		poolKeyHash,
		snap,
	)
	if err != nil {
		return err
	}
	if skipEligibility {
		return nil
	}
	if totalStake == 0 {
		// leaderEligibilityStake already rejected an absent or zero pool
		// row, so reaching here means the producer holds stake while the
		// network-wide denominator reads zero: a dingo-side storage or
		// computation gap rather than an empty network, and a threshold
		// with no denominator to divide by. Accepting the block would
		// admit a producer nothing verified, so only an explicit override may
		// bypass it.
		if ls.config.SkipLeaderStakeThresholdCheck {
			ls.config.Logger.Warn(
				"leader eligibility unevaluable: total active stake is zero; trusting block (explicit override)",
				"slot",
				block.SlotNumber(),
				"epoch",
				epochId,
				"snapshot_epoch",
				snapshotEpoch,
				"snapshot_type",
				snapshotType,
				"component",
				"ledger",
			)
			return nil
		}
		// Classified as an unavailable snapshot so header verification
		// running ahead of the ledger apply cursor defers instead of
		// rejecting. Once the cursor catches up, the same state is a hard
		// rejection.
		return fmt.Errorf(
			"%w: block header verification rejected at slot %d: "+
				"total active stake for epoch %d snapshot %s is zero "+
				"while producer pool %x holds stake",
			errLeaderStakeSnapshotUnavailable,
			block.SlotNumber(),
			snapshotEpoch,
			snapshotType,
			poolKeyHash[:],
		)
	}

	// Use the genesis Rat directly to avoid a float64 precision roundtrip.
	// Invalid coefficients cannot produce a leader-eligibility decision.
	activeSlotCoeffRat := ls.activeSlotCoeffRat()
	if activeSlotCoeffRat == nil || activeSlotCoeffRat.Sign() <= 0 {
		// Without the coefficient eligibility
		// cannot be evaluated at all. Unlike a missing snapshot this is a
		// genesis/configuration fault that the apply cursor never
		// resolves, so it is rejected outright rather than deferred.
		if ls.config.SkipLeaderStakeThresholdCheck {
			ls.config.Logger.Warn(
				"leader eligibility unevaluable: active slot coefficient unavailable or non-positive; trusting block (explicit override)",
				"slot",
				block.SlotNumber(),
				"component",
				"ledger",
			)
			return nil
		}
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"active slot coefficient unavailable or non-positive; "+
				"leader eligibility cannot be evaluated",
			block.SlotNumber(),
		)
	}

	// Consensus mode determines the VRF leader-value derivation path.
	mode, modeErr := ls.consensusModeForEpoch(ctx, epochId)
	if modeErr != nil {
		// The mode selects both the leader-value derivation and the
		// eligibility predicate, so without it eligibility cannot be evaluated. The era
		// shape it is resolved from comes from the local node configuration,
		// so an unresolvable mode is not the peer's fault: defer instead of
		// recycling the connection that served the header.
		return fmt.Errorf(
			"%w: block header verification deferred at slot %d: %w",
			errHeaderVerificationDeferred,
			block.SlotNumber(),
			modeErr,
		)
	}

	// Extract the VRF output from the header body CBOR.
	vrfResult, ok, err := headerVrfResultFromBodyCbor(block.Header())
	if err != nil {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"extract VRF result: %w",
			block.SlotNumber(),
			err,
		)
	}
	if !ok || len(vrfResult.Output) == 0 {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"VRF output unavailable for eligibility check",
			block.SlotNumber(),
		)
	}

	// Prepare the finite E34 predicate for this stake distribution.
	eligibility, err := consensus.NewLeaderEligibility(
		poolStake,
		totalStake,
		activeSlotCoeffRat,
		mode,
	)
	if err != nil {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"prepare leader eligibility: %w",
			block.SlotNumber(),
			err,
		)
	}
	eligible, err := checkLeaderVRFOutput(
		eligibility,
		vrfResult.Output,
		ls.PQConfig(),
	)
	if err != nil {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"check VRF leader eligibility: %w",
			block.SlotNumber(),
			err,
		)
	}
	if !eligible {
		// The leadership stake includes reward-account balances:
		// refreshRewardLiveStakeAggregate stores total_stake =
		// utxo_stake + reward_stake (reward_stake from account.reward) and
		// GetLiveStakeInputsForPools selects total_stake; the historical
		// reconstruction adds the same term in getStakeByPoolsAtSlot. An
		// earlier comment here claimed the stake was delegated UTxO only.
		// That was stale, and a wedge diagnosis was built on it rather
		// than on the code.
		//
		// An explicit SkipLeaderStakeThresholdCheck override downgrades this
		// rejection to a warning; all cryptographic header checks above
		// still passed. No network profile sets it.
		if ls.config.SkipLeaderStakeThresholdCheck {
			ls.config.Logger.Warn(
				"producer pool does not satisfy leader eligibility; trusting block (explicit override)",
				"slot",
				block.SlotNumber(),
				"pool",
				hex.EncodeToString(poolKeyHash[:]),
				"pool_stake",
				poolStake,
				"total_stake",
				totalStake,
				"epoch",
				epochId,
				"snapshot_epoch",
				snapshotEpoch,
				"snapshot_type",
				snapshotType,
				"component",
				"ledger",
			)
			return nil
		}
		// Counted here rather than at the top of the branch: the bypass
		// above trusts the block, so counting before it would report
		// rejections that never happened.
		ls.metrics.incLeaderThresholdRejections()
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"producer pool %x does not satisfy leader eligibility "+
				"(pool stake: %d, total stake: %d, epoch: %d, snapshot_epoch: %d, snapshot_type: %s)",
			block.SlotNumber(),
			poolKeyHash[:],
			poolStake,
			totalStake,
			epochId,
			snapshotEpoch,
			snapshotType,
		)
	}

	return nil
}

// poolSnapshotPruned reports whether the pool-stake rows for an epoch are
// gone because they fell below the retention window (currentEpoch-3, see
// snapshot.Manager.cleanupOldSnapshots). Pruning deletes whole epochs, and
// epoch_summary rows survive it, so an epoch with no rows at all is the
// signature; a populated snapshot that lacks the pool is not pruned.
func (ls *LedgerState) poolSnapshotPruned(
	snapshotEpoch uint64,
	snapshotType string,
) bool {
	current := ls.loadConsensusSnapshot().currentEpoch.EpochId
	if current < 3 || snapshotEpoch >= current-3 {
		return false
	}
	rows, err := ls.ledgerDB().GetPoolStakeSnapshotsByEpoch(
		snapshotEpoch,
		snapshotType,
		nil,
	)
	return err == nil && len(rows) == 0
}

// electingSnapshot is the producing pool's stake snapshot row for the snapshot
// that elects a header, resolved once per header. Both the VRF-key cutoff and
// the leader stake are derived from it, so reading it per consumer repeats a
// metadata query for the same (epoch, type, pool).
type electingSnapshot struct {
	// epoch and kind identify the snapshot: the mark snapshot of
	// praos.StakeSnapshotEpoch, or the Mithril-imported active distribution.
	epoch uint64
	kind  string
	// epochCache is the pinned cache the selection was made against.
	epochCache []models.Epoch
	// selErr is the failure to decide which snapshot elects the header. When
	// set, no row was read.
	selErr error
	// row and rowErr are the GetPoolStakeSnapshot result.
	row    *models.PoolStakeSnapshot
	rowErr error
	// view bounds the registration fallback used when the snapshot cannot
	// place the producer's VRF key.
	view headerLedgerView
}

// resolveElectingSnapshot decides which snapshot elects block and reads the
// pool's row from it. Each consumer reports selErr and rowErr in its own terms.
func (ls *LedgerState) resolveElectingSnapshot(
	block ledger.Block,
	epochId uint64,
	poolKeyHash lcommon.PoolKeyHash,
	epochCache []models.Epoch,
) electingSnapshot {
	return ls.resolveElectingSnapshotAtSlot(
		block.SlotNumber(), epochId, poolKeyHash, epochCache, nil,
	)
}

func (ls *LedgerState) resolveElectingSnapshotAtSlot(
	slot, epochId uint64,
	poolKeyHash lcommon.PoolKeyHash,
	epochCache []models.Epoch,
	txn ledgerdb.Txn,
) electingSnapshot {
	snap := electingSnapshot{
		epoch: leaderStakeSnapshotEpochInCache(epochId, epochCache),
		kind:  models.PoolStakeSnapshotTypeMark,

		epochCache: epochCache,
	}
	useImportedActive, err := ls.shouldUseImportedActivePoolDistributionAtSlot(
		slot,
		epochId,
		epochCache,
	)
	if err != nil {
		snap.selErr = headerStateLookupErr(err)
		return snap
	}
	if useImportedActive {
		snap.epoch = epochId
		snap.kind = models.PoolStakeSnapshotTypeActive
	}
	row, err := ls.ledgerDB().GetPoolStakeSnapshot(
		snap.epoch,
		snap.kind,
		poolKeyHash[:],
		txn,
	)
	snap.row, snap.rowErr = row, headerStateLookupErr(err)
	return snap
}

// resolveElectingSnapshotForBlock is resolveElectingSnapshot for the block's own
// producer. Byron has no pool election, and both consumers return before using
// the result.
func (ls *LedgerState) resolveElectingSnapshotForBlock(
	block ledger.Block,
	epochId uint64,
	epochCache []models.Epoch,
) electingSnapshot {
	if block.Era().Id == byron.EraIdByron {
		return electingSnapshot{}
	}
	return ls.resolveElectingSnapshot(
		block,
		epochId,
		issuer.PoolKeyHash(block),
		epochCache,
	)
}

func (ls *LedgerState) leaderEligibilityStakeFromSnapshot(
	block ledger.Block,
	epochId uint64,
	poolKeyHash lcommon.PoolKeyHash,
	snap electingSnapshot,
) (uint64, uint64, uint64, string, bool, error) {
	if snap.selErr != nil {
		return 0, 0, epochId, models.PoolStakeSnapshotTypeActive, false,
			snap.selErr
	}
	if snap.kind == models.PoolStakeSnapshotTypeActive {
		snapshot, err := snap.row, snap.rowErr
		if err != nil {
			return 0, 0, epochId, models.PoolStakeSnapshotTypeActive, false,
				fmt.Errorf(
					"block header verification rejected at slot %d: "+
						"lookup active pool distribution: %w",
					block.SlotNumber(),
					err,
				)
		}
		if snapshot == nil ||
			snapshot.TotalStake == 0 ||
			snapshot.StakeDenominator == 0 {
			// Mirror the mark path below and separate a storage gap from
			// genuine ineligibility. A zero denominator leaves the
			// threshold with no divisor, and an imported distribution
			// holding no pools at all cannot be the certified nesPd
			// (which is always populated); both mean dingo cannot yet
			// answer, so they are classified as unavailable and header
			// verification ahead of the apply cursor defers. A pool
			// simply absent from a populated distribution is an
			// authoritative answer -- cardano-ledger's VRFKeyUnknown --
			// and stays a rejection.
			unavailable := snapshot != nil && snapshot.StakeDenominator == 0
			if !unavailable {
				if total, terr := ls.ledgerDB().GetTotalActiveStake(
					epochId,
					models.PoolStakeSnapshotTypeActive,
					nil,
				); terr == nil && total == 0 {
					unavailable = true
				}
			}
			if unavailable {
				return 0, 0, epochId,
					models.PoolStakeSnapshotTypeActive, false,
					fmt.Errorf(
						"%w: block header verification rejected at slot %d: "+
							"producer pool %x missing from active pool distribution "+
							"for epoch %d (imported distribution is incomplete)",
						errLeaderStakeSnapshotUnavailable,
						block.SlotNumber(),
						poolKeyHash[:],
						epochId,
					)
			}
			return 0, 0, epochId, models.PoolStakeSnapshotTypeActive, false,
				fmt.Errorf(
					"block header verification rejected at slot %d: "+
						"producer pool %x missing from active pool distribution for epoch %d",
					block.SlotNumber(),
					poolKeyHash[:],
					epochId,
				)
		}
		return uint64(snapshot.TotalStake),
			uint64(snapshot.StakeDenominator),
			epochId,
			models.PoolStakeSnapshotTypeActive,
			false,
			nil
	}

	snapshotEpoch := snap.epoch
	snapshotType := snap.kind
	snapshot, err := snap.row, snap.rowErr
	if err != nil {
		return 0, 0, snapshotEpoch, snapshotType, false,
			fmt.Errorf(
				"block header verification rejected at slot %d: "+
					"lookup pool stake: %w",
				block.SlotNumber(),
				err,
			)
	}
	if snapshot == nil || snapshot.TotalStake == 0 {
		if ls.poolSnapshotPruned(snapshotEpoch, snapshotType) {
			return 0, 0, snapshotEpoch, snapshotType, false,
				fmt.Errorf(
					"%w: %w: block header verification rejected at slot %d: "+
						"epoch %d mark snapshot is below the retention window",
					errLeaderStakeSnapshotUnavailable,
					errPoolSnapshotPruned,
					block.SlotNumber(),
					snapshotEpoch,
				)
		}
		// Mirror cardano-ledger: a pool absent from the leader stake
		// distribution is a hard rejection (the reference node's
		// VRFKeyUnknown). The reference distribution (nesPd) is always
		// populated, so an empty epoch snapshot here signals a dingo-side
		// storage or computation gap (corrupt DB, incomplete Mithril import,
		// pruned history) rather than genuine pool ineligibility. Surface that
		// distinction to operators without changing the reject decision.
		diag := "pool is absent from the epoch distribution"
		if total, terr := ls.ledgerDB().GetTotalActiveStake(
			snapshotEpoch,
			snapshotType,
			nil,
		); terr == nil && total == 0 {
			diag = "epoch mark snapshot is empty (no pools) - likely a " +
				"storage or computation gap, not pool ineligibility"
			return 0, 0, snapshotEpoch, snapshotType, false,
				fmt.Errorf(
					"%w: "+
						"block header verification rejected at slot %d: "+
						"producer pool %x has no stake in epoch %d snapshot (%s)",
					errLeaderStakeSnapshotUnavailable,
					block.SlotNumber(),
					poolKeyHash[:],
					snapshotEpoch,
					diag,
				)
		}
		return 0, 0, snapshotEpoch, snapshotType, false,
			fmt.Errorf(
				"block header verification rejected at slot %d: "+
					"producer pool %x has no stake in epoch %d snapshot (%s)",
				block.SlotNumber(),
				poolKeyHash[:],
				snapshotEpoch,
				diag,
			)
	}
	if ls.shouldSkipPostMithrilMarkEligibilityWithCache(
		snapshot, snapshotEpoch, snap.epochCache,
	) {
		// The reconstructed row makes a hard threshold *comparison* unsafe,
		// but that means eligibility is unevaluable, not automatically
		// satisfied. Mirror the zero-active-stake and missing-coefficient
		// guards above: only an explicit override may trust the block anyway;
		// the default must reject (wrapped so
		// header verification running ahead of the ledger apply cursor
		// defers instead).
		if ls.config.SkipLeaderStakeThresholdCheck {
			if ls.config.Logger != nil {
				ls.config.Logger.Warn(
					"skipping leader eligibility check: post-Mithril mark snapshot was reconstructed after the target boundary (explicit override)",
					"slot",
					block.SlotNumber(),
					"epoch",
					epochId,
					"snapshot_epoch",
					snapshotEpoch,
					"snapshot_type",
					snapshotType,
					"captured_slot",
					snapshot.CapturedSlot,
					"component",
					"ledger",
				)
			}
			return uint64(snapshot.TotalStake), 0, snapshotEpoch, snapshotType,
				true, nil
		}
		return 0, 0, snapshotEpoch, snapshotType, false,
			fmt.Errorf(
				"%w: block header verification rejected at slot %d: "+
					"post-Mithril mark snapshot for epoch %d was "+
					"reconstructed after the target boundary "+
					"(captured slot %d); leader eligibility for "+
					"producer pool %x cannot be evaluated",
				errLeaderStakeSnapshotUnavailable,
				block.SlotNumber(),
				snapshotEpoch,
				snapshot.CapturedSlot,
				poolKeyHash[:],
			)
	}
	totalStake, err := ls.ledgerDB().GetTotalActiveStake(
		snapshotEpoch,
		snapshotType,
		nil,
	)
	if err != nil {
		return 0, 0, snapshotEpoch, snapshotType, false,
			fmt.Errorf(
				"block header verification rejected at slot %d: "+
					"lookup total active stake: %w",
				block.SlotNumber(),
				headerStateLookupErr(err),
			)
	}
	return uint64(snapshot.TotalStake), totalStake, snapshotEpoch, snapshotType,
		false, nil
}

// shouldSkipPostMithrilMarkEligibilityWithCache reports whether a mark row
// was reconstructed from live state after its target boundary and cannot
// safely drive hard leader-threshold rejection. New imports retain the
// certified NewEpochState.SnapShots boundary slot. Older imports used the
// Mithril anchor itself as CapturedSlot, so that exact legacy provenance is
// accepted too; startup-synthesized historical rows use another post-boundary
// slot and remain conservative.
//
// This is the most consequential of the decisions header verification makes
// from the epoch cache: it admits a block whose stake eligibility nothing
// checked. Deciding it from a different cache generation than the VRF key and
// the snapshot selection is the same hazard, so it takes the pinned cache too.
func (ls *LedgerState) shouldSkipPostMithrilMarkEligibilityWithCache(
	snapshot *models.PoolStakeSnapshot,
	snapshotEpoch uint64,
	epochCache []models.Epoch,
) bool {
	if snapshot == nil ||
		snapshot.SnapshotType != models.PoolStakeSnapshotTypeMark ||
		snapshot.CapturedSlot == 0 {
		return false
	}

	ls.RLock()
	mithrilLedgerSlot := ls.mithrilLedgerSlot
	ls.RUnlock()

	if mithrilLedgerSlot == 0 {
		return false
	}
	if snapshot.CapturedSlot == mithrilLedgerSlot {
		return false
	}
	for _, ep := range epochCache {
		if ep.EpochId != snapshotEpoch || ep.LengthInSlots == 0 {
			continue
		}
		return snapshot.CapturedSlot >= ep.StartSlot
	}
	return false
}

// shouldUseImportedActivePoolDistributionAtSlot resolves the Mithril trust
// boundary against a caller-supplied epoch cache.
//
// This selection decides *which* snapshot elects the block, and both halves of
// header verification consume it: the VRF-key cutoff and the leader stake. A
// second, unpinned read of the live cache here would let those two halves
// disagree about the electing snapshot across an epoch rollover or a rollback,
// which is the divergence threading epochId through this path exists to
// prevent.
func (ls *LedgerState) shouldUseImportedActivePoolDistributionAtSlot(
	slot uint64,
	epochId uint64,
	epochCache []models.Epoch,
) (bool, error) {
	if ls.mithrilLedgerSlot == 0 || slot <= ls.mithrilLedgerSlot {
		return false, nil
	}
	mithrilEpoch, err := epochForSlotInCache(epochCache, ls.mithrilLedgerSlot)
	if err != nil {
		return false, fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"resolve Mithril trust boundary epoch: %w",
			slot,
			err,
		)
	}
	return epochId == mithrilEpoch.EpochId, nil
}

// electingVrfKeyHashFromSnapshotWithContext returns the VRF key hash the
// producing pool had registered when the snapshot that elected it was
// captured.
//
// A pool may rotate its VRF key, and doing so does not retroactively change the
// key it was elected under: the leader schedule for an epoch is built from a
// stake snapshot captured at an earlier boundary, and the producer signs with
// the key registered at that capture. Comparing against the live registration
// rejects every block the pool makes for the rest of the epoch it rotated in,
// and the reject/rewind/refetch cycle does not converge.
//
// cardano-ledger carries the key in the pool distribution itself
// (IndividualPoolStake.individualPoolStakeVrf), captured with the stake.
// pool_stake_snapshot does the same for imported snapshots. Rows without that
// field resolve the key from registration history as of the
// snapshot's parameter cutoff, which gives the same key when the chain's
// certificate history is intact.
//
// Falling back to the live registration is safe only when no snapshot is
// available. A present snapshot with no historical registration means the
// database cannot answer the consensus-critical question; using the live key
// would reintroduce the rotation wedge this lookup avoids.
func (ls *LedgerState) electingVrfKeyHashFromSnapshotWithContext(
	ctx context.Context,
	poolKeyHash lcommon.PoolKeyHash,
	epochCache []models.Epoch,
	snap electingSnapshot,
) (lcommon.Blake2b256, bool, error) {
	txn := ls.ledgerDB().BeginLedgerOnly(ctx, false)
	defer txn.Release()
	return ls.electingVrfKeyHashFromSnapshotWithTxn(
		ctx,
		poolKeyHash,
		epochCache,
		snap,
		txn,
	)
}

func (ls *LedgerState) electingVrfKeyHashFromSnapshotWithTxn(
	ctx context.Context,
	poolKeyHash lcommon.PoolKeyHash,
	epochCache []models.Epoch,
	snap electingSnapshot,
	txn ledgerdb.Txn,
) (lcommon.Blake2b256, bool, error) {
	if snap.row != nil && len(snap.row.VrfKeyHash) > 0 {
		hash, err := lcommon.NewBlake2b256Checked(snap.row.VrfKeyHash)
		if err != nil {
			return lcommon.Blake2b256{}, false, headerStateLookupErr(fmt.Errorf(
				"snapshot VRF key hash for pool %x: %w",
				poolKeyHash[:],
				err,
			))
		}
		return hash, true, nil
	}
	cutoffSlot, capturedSlot, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
		snap,
		epochCache,
	)
	if err != nil {
		return lcommon.Blake2b256{}, false, err
	}
	if ok {
		var vrfKeyHash []byte
		var found bool
		memoKey := electingVrfMemoKey{
			pool:         poolKeyHash,
			cutoffSlot:   cutoffSlot,
			capturedSlot: capturedSlot,
		}
		// Captured before electingVrfMemoStable reads the tip; see
		// electingVrfMemo for the ordering this relies on.
		memoGeneration := ls.electingVrfMemo.currentGeneration()
		memoizable := ls.mithrilLedgerSlot == 0 &&
			ls.electingVrfMemoStable(cutoffSlot, capturedSlot)
		if memoizable {
			if hash, hit := ls.electingVrfMemo.get(memoKey); hit {
				return hash, true, nil
			}
		}
		vrfKeyHash, found, err = ls.ledgerDB().GetPoolVrfKeyHashAtSlot(
			poolKeyHash[:],
			cutoffSlot,
			txn,
		)
		if err != nil {
			return lcommon.Blake2b256{}, false, headerStateLookupErr(err)
		}
		// An empty value is a registration row without a VRF key, which is a
		// miss. Any other wrong length is a malformed stored hash: reading it
		// as a miss would resolve a different registration's key below.
		if found && len(vrfKeyHash) > 0 {
			hash, err := lcommon.NewBlake2b256Checked(vrfKeyHash)
			if err != nil {
				return lcommon.Blake2b256{}, false, headerStateLookupErr(fmt.Errorf(
					"VRF key hash at cutoff slot %d for pool %x: %w",
					cutoffSlot,
					poolKeyHash[:],
					err,
				))
			}
			if memoizable {
				ls.electingVrfMemo.put(memoGeneration, memoKey, hash)
			}
			return hash, true, nil
		}
		// No registration in force at the cutoff. That is not a gap in
		// history: cardano-ledger's POOL rule inserts a pool's FIRST
		// registration into psStakePools immediately and defers only a
		// re-registration through psFutureStakePoolParams, so a pool that
		// first registered inside the captured epoch is already in the
		// snapshot with that registration's key. Resolve the earliest
		// registration at or before the capture, which is what psStakePools
		// holds for it. Earliest rather than latest: if the pool also
		// re-registered in that same epoch, the re-registration was deferred
		// and is not the key the snapshot carries.
		vrfKeyHash, found, err = ls.ledgerDB().GetPoolEarliestVrfKeyHashAtSlot(
			poolKeyHash[:],
			capturedSlot,
			txn,
		)
		if err != nil {
			return lcommon.Blake2b256{}, false, headerStateLookupErr(err)
		}
		if found && len(vrfKeyHash) > 0 {
			hash, err := lcommon.NewBlake2b256Checked(vrfKeyHash)
			if err != nil {
				return lcommon.Blake2b256{}, false, headerStateLookupErr(fmt.Errorf(
					"VRF key hash at capture slot %d for pool %x: %w",
					capturedSlot,
					poolKeyHash[:],
					err,
				))
			}
			if memoizable {
				ls.electingVrfMemo.put(memoGeneration, memoKey, hash)
			}
			return hash, true, nil
		}
		return lcommon.Blake2b256{}, false, fmt.Errorf(
			"%w at cutoff slot %d or capture slot %d for pool %x",
			errVrfKeyRegistrationHistoryUnavailable,
			cutoffSlot,
			capturedSlot,
			poolKeyHash[:],
		)
	}
	if snap.view.fork {
		return ls.registeredVrfKeyHashAtForkIntersection(
			poolKeyHash,
			snap.view.intersection.Slot,
			txn,
		)
	}
	pool, err := ls.ledgerDB().GetPoolVrfState(ctx, poolKeyHash, txn)
	if err != nil {
		return lcommon.Blake2b256{}, false, headerStateLookupErr(err)
	}
	hash, ok, err := registeredPoolVrfKeyHash(pool)
	return hash, ok, headerStateLookupErr(err)
}

// registeredVrfKeyHashAtForkIntersection resolves the VRF key hash of the
// registration in force at a fork's intersection. The live pool row carries
// the selected chain's latest registration, which may be a registration or
// re-key the selected chain made after the fork diverged.
func (ls *LedgerState) registeredVrfKeyHashAtForkIntersection(
	poolKeyHash lcommon.PoolKeyHash,
	intersectionSlot uint64,
	txn ledgerdb.Txn,
) (lcommon.Blake2b256, bool, error) {
	vrfKeyHash, found, err := ls.ledgerDB().GetPoolVrfKeyHashAtSlot(
		poolKeyHash[:],
		intersectionSlot,
		txn,
	)
	if err != nil {
		return lcommon.Blake2b256{}, false, headerStateLookupErr(err)
	}
	if !found {
		return lcommon.Blake2b256{}, false, fmt.Errorf(
			"%w: no registration for pool %x at fork intersection slot %d",
			models.ErrPoolNotFound,
			poolKeyHash[:],
			intersectionSlot,
		)
	}
	if len(vrfKeyHash) == 0 {
		return lcommon.Blake2b256{}, false, nil
	}
	hash, err := lcommon.NewBlake2b256Checked(vrfKeyHash)
	if err != nil {
		return lcommon.Blake2b256{}, false, headerStateLookupErr(fmt.Errorf(
			"VRF key hash at fork intersection slot %d for pool %x: %w",
			intersectionSlot,
			poolKeyHash[:],
			err,
		))
	}
	return hash, true, nil
}

// electingPoolParamsCutoffSlotFromSnapshot reports the last slot whose pool
// registrations are reflected in the snapshot that elected the producer.
//
// Which slot that is depends on the era whose EPOCH rule produced the snapshot,
// because the two rules involved run in the opposite order on either side of
// the Dijkstra hard fork. The merge of psFutureStakePoolParams
// into psStakePools -- where a re-registration submitted during the epoch
// waits -- lives in cardano-ledger's POOLREAP rule; SNAP is what freezes the
// snapshot. The EPOCH rule sequences them:
//
//   - Conway and earlier run SNAP first, then POOLREAP
//     (Conway.Rules.Epoch: `trans @(EraRule "SNAP")` precedes
//     `trans @(EraRule "POOLREAP")`). The snapshot taken at the boundary out
//     of epoch N is captured before that epoch's re-registrations merge, so it
//     still carries the parameters in force through the end of N-1. The cutoff
//     is the last slot of the epoch preceding the capture.
//
//   - Dijkstra runs POOLREAP first, then SNAP
//     (Dijkstra.Rules.Epoch: POOLREAP is the first transition in
//     epochTransition, SNAP the last). The re-registrations submitted during
//     epoch N are merged before the snapshot is frozen, so the snapshot
//     carries them. The cutoff is the capture slot itself.
//
// Both halves are load-bearing and each was learned from a node wedging on a
// canonical block.
//
// On Preview (Conway) a pool rotated its VRF key at slot 3279920 (epoch 37)
// and the chain kept electing it on the old key through epoch 39. Binding the
// key to the capture slot (3283199, after the rotation) resolves the new key
// and wedges epoch 39, one epoch later than the wedge that binding to the live
// registration produces.
//
// On a Dijkstra network a pool rotated its VRF key at slot 639855 (epoch 29,
// epochs of 21600 slots from 604800). The mark snapshot electing epoch 31 was
// captured at 647999, and the chain elected the pool on the rotated key from
// epoch 31. Lagging the cutoff to 626399 resolves the pre-rotation key and
// wedges on the first block the pool produces after the rotation is in force.
//
// For the lagged case the cutoff is the last slot of the epoch preceding the
// one the snapshot was captured in, which is exactly the capture slot of the
// previous snapshot. Deriving it from the epoch boundary rather than reading
// that snapshot row keeps it defined for a pool that is absent from the
// earlier snapshot.
func (ls *LedgerState) electingPoolParamsCutoffSlotFromSnapshot(
	snap electingSnapshot,
	epochCache []models.Epoch,
) (cutoffSlot uint64, capturedSlot uint64, ok bool, err error) {
	if snap.selErr != nil {
		return 0, 0, false, snap.selErr
	}
	snapshot := snap.row
	if snap.rowErr != nil || snapshot == nil || snapshot.CapturedSlot == 0 {
		return 0, 0, false, snap.rowErr
	}
	capturedEpoch, err := epochForSlotInCache(epochCache, snapshot.CapturedSlot)
	if err != nil {
		// The capture predates the epoch cache, so the parameter cutoff
		// cannot be placed. Report unavailable rather than guessing; the
		// caller falls back to the live registration only when no snapshot
		// exists.
		return 0, 0, false, nil //nolint:nilerr // unplaceable capture is "unavailable", not an error
	}
	var snapshotEpoch *models.Epoch
	for i := range epochCache {
		if epochCache[i].EpochId == snap.epoch {
			snapshotEpoch = &epochCache[i]
			break
		}
	}
	if snapshotEpoch == nil {
		return 0, 0, false, nil
	}
	if poolParamsMergedBeforeSnapshot(snapshotEpoch.EraId) {
		// POOLREAP ran before SNAP, so the capture already carries every
		// registration accepted through the end of the captured epoch.
		// Returning the capture slot for both values also makes the
		// GetPoolEarliestVrfKeyHashAtSlot fallback in
		// electingVrfKeyHashFromSnapshot a no-op here, which is correct: that
		// fallback exists for the deferral this era does not have, and it
		// searches the same range the primary lookup just searched.
		return snapshot.CapturedSlot, snapshot.CapturedSlot, true, nil
	}
	if capturedEpoch.StartSlot == 0 {
		// Captured in the first epoch: there is no preceding epoch to take
		// parameters from, so registration history cannot answer.
		return 0, 0, false, nil
	}
	return capturedEpoch.StartSlot - 1, snapshot.CapturedSlot, true, nil
}

// poolParamsMergedBeforeSnapshot reports whether the EPOCH rule that produced
// a stake snapshot merges
// psFutureStakePoolParams into psStakePools before SNAP freezes the snapshot.
//
// The hard-fork combinator translates the state at the era bound before TICK,
// so a snapshot made at a transition boundary follows the incoming epoch's
// EPOCH rule even though its CapturedSlot is the outgoing epoch's final slot.
func poolParamsMergedBeforeSnapshot(eraId uint) bool {
	return eraId >= dijkstra.EraIdDijkstra
}

// verifyRegisteredVrfKeyFromSnapshot checks the header's VRF verification key
// against the key the producing pool registered on-chain.
// The block's VRF proof is validated only against this embedded key, and the
// leader-eligibility threshold uses its output, so binding it to the pool's
// registered VRF key is what prevents an attacker from grinding VRF keys to
// win slots. Mirrors gouroboros VerifyBlock's stake-pool VRF-key check, which
// dingo's crypto path skips via SkipStakePoolValidation.
func (ls *LedgerState) verifyRegisteredVrfKeyFromSnapshot(
	ctx context.Context,
	block ledger.Block,
	epochCache []models.Epoch,
	snap electingSnapshot,
) error {
	// Byron (PBFT) blocks have no pool-registered VRF key.
	if block.Era().Id == byron.EraIdByron {
		return nil
	}
	// A VRF-free header carries no key; header crypto verification has
	// already required it empty.
	if ls.vrfFree() {
		return nil
	}
	poolKeyHash := issuer.PoolKeyHash(block)
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(block.Header())
	if err != nil {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"extract VRF key: %w",
			block.SlotNumber(),
			err,
		)
	}
	if !ok || len(vrfKey) == 0 {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"VRF key unavailable for registration check",
			block.SlotNumber(),
		)
	}
	registeredVrfKeyHash, ok, err := ls.electingVrfKeyHashFromSnapshotWithContext(
		ctx,
		poolKeyHash,
		epochCache,
		snap,
	)
	if err != nil {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"producer pool %x registration lookup failed: %w",
			block.SlotNumber(),
			poolKeyHash[:],
			err,
		)
	}
	if !ok {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"producer pool %x registered VRF key hash unavailable",
			block.SlotNumber(),
			poolKeyHash[:],
		)
	}
	headerVrfKeyHash := lcommon.Blake2b256Hash(vrfKey)
	if !bytes.Equal(registeredVrfKeyHash.Bytes(), headerVrfKeyHash.Bytes()) {
		return fmt.Errorf(
			"block header verification rejected at slot %d: "+
				"producer pool %x VRF key does not match registered VRF key "+
				"(header %x, registered %x)",
			block.SlotNumber(),
			poolKeyHash[:],
			headerVrfKeyHash.Bytes(),
			registeredVrfKeyHash.Bytes(),
		)
	}
	return nil
}

// registeredPoolVrfKeyHash resolves the VRF key hash a pool is currently
// held to: its latest registration's, or the pool row's when that
// registration carries none. An empty value is absent; any other wrong length
// is a malformed stored hash and fails, because reading it as absent would
// silently substitute the fallback key.
func registeredPoolVrfKeyHash(
	pool *models.Pool,
) (lcommon.Blake2b256, bool, error) {
	var vrfHash lcommon.Blake2b256
	if pool == nil {
		return vrfHash, false, nil
	}
	if len(pool.Registration) == 0 {
		return vrfHash, false, nil
	}
	if len(pool.Registration[0].VrfKeyHash) > 0 {
		hash, err := lcommon.NewBlake2b256Checked(
			pool.Registration[0].VrfKeyHash,
		)
		if err != nil {
			return vrfHash, false, fmt.Errorf(
				"registered VRF key hash for pool %x: %w",
				pool.PoolKeyHash,
				err,
			)
		}
		return hash, true, nil
	}
	if len(pool.VrfKeyHash) == 0 {
		return vrfHash, false, nil
	}
	hash, err := lcommon.NewBlake2b256Checked(pool.VrfKeyHash)
	if err != nil {
		return vrfHash, false, fmt.Errorf(
			"VRF key hash for pool %x: %w",
			pool.PoolKeyHash,
			err,
		)
	}
	return hash, true, nil
}

// registeredPoolVrfKeyHashAsOfSlot is registeredPoolVrfKeyHash's
// point-in-time counterpart: it resolves the VRF key hash a pool was held
// to as of a specific historical slot rather than its current one.
//
// pool.Registration is loaded (loadPoolsAssociations) ordered added_slot
// DESC, so the first entry at or before slot is the registration that was
// in force at that point -- the same "later re-registration wins" rule
// registeredPoolVrfKeyHash applies for "now", just bounded to a slot in the
// past. A pool that re-registers with a new VRF key after slot must not
// have that later key attributed to it here: a
// pinned GetStakeDistribution reply pairs each pool's historical stake with
// the key that was actually in force at that slot, not whatever is
// registered today.
//
// Unlike registeredPoolVrfKeyHash, this does not fall back to pool.VrfKeyHash
// on a miss: that field is the pool's current, always-latest VRF key, and
// falling back to it here would silently reintroduce the same bug for any
// pool with no registration on record at or before slot.
func registeredPoolVrfKeyHashAsOfSlot(
	pool *models.Pool,
	slot uint64,
) (lcommon.Blake2b256, bool, error) {
	var vrfHash lcommon.Blake2b256
	if pool == nil {
		return vrfHash, false, nil
	}
	for _, reg := range pool.Registration {
		if reg.AddedSlot > slot {
			continue
		}
		if len(reg.VrfKeyHash) == 0 {
			return vrfHash, false, nil
		}
		hash, err := lcommon.NewBlake2b256Checked(reg.VrfKeyHash)
		if err != nil {
			return vrfHash, false, fmt.Errorf(
				"VRF key hash for pool %x as of slot %d: %w",
				pool.PoolKeyHash,
				slot,
				err,
			)
		}
		return hash, true, nil
	}
	return vrfHash, false, nil
}

// maxKESEvolutions returns the maximum number of KES evolutions allowed before
// an operational certificate expires, from Shelley genesis. Returns 0 when the
// genesis is unavailable or carries a non-positive value; the caller,
// verifyOpCertHeaderCrypto, treats that 0 as a configuration error and fails
// closed rather than falling back to a lighter guard.
func (ls *LedgerState) maxKESEvolutions() uint64 {
	if ls.config.CardanoNodeConfig == nil {
		return 0
	}
	shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if shelleyGenesis == nil || shelleyGenesis.MaxKESEvolutions <= 0 {
		return 0
	}
	return uint64(shelleyGenesis.MaxKESEvolutions) // #nosec G115 -- guarded > 0
}

// epochNonceHexCacheEntry keeps the nonce that produced its hexadecimal form.
// The nonce is copied at insertion because callers can reuse their backing
// storage after verification returns.
type epochNonceHexCacheEntry struct {
	nonce []byte
	hex   string
}

func (ls *LedgerState) epochNonceHex(epochId uint64, nonce []byte) string {
	ls.RLock()
	cachedNonce, ok := ls.epochNonceHexCache[epochId]
	ls.RUnlock()
	if ok && bytes.Equal(cachedNonce.nonce, nonce) {
		return cachedNonce.hex
	}
	ls.Lock()
	defer ls.Unlock()
	if cachedNonce, ok := ls.epochNonceHexCache[epochId]; ok &&
		bytes.Equal(cachedNonce.nonce, nonce) {
		return cachedNonce.hex
	}
	nonceHex := hex.EncodeToString(nonce)
	if ls.epochNonceHexCache == nil {
		ls.epochNonceHexCache = make(map[uint64]epochNonceHexCacheEntry)
	}
	ls.epochNonceHexCache[epochId] = epochNonceHexCacheEntry{
		nonce: slices.Clone(nonce),
		hex:   nonceHex,
	}
	return nonceHex
}

// epochForSlot searches the currently published epoch-cache snapshot for the
// epoch containing the given slot.
//
// Returns the matching epoch or an error if no epoch covers the slot.
func (ls *LedgerState) epochForSlot(slot uint64) (models.Epoch, error) {
	snapshot := ls.loadConsensusSnapshot()
	if snapshot == nil {
		return models.Epoch{}, errors.New(
			"epoch cache snapshot not yet published",
		)
	}
	return epochForSlotInCache(snapshot.epochCache, slot)
}

// errEpochCacheEmpty reports a lookup against a cache holding no epochs.
var errEpochCacheEmpty = errors.New("epoch cache is empty")

// epochForSlotInCache resolves a slot to its epoch against a caller-supplied
// epoch-cache snapshot. Callers that resolve several slots and must see one
// coherent view (e.g. computing a single retention floor) capture the cache
// once and pass it here, so a concurrent epoch-cache publication or rollback
// cannot interleave a different generation between lookups.
func epochForSlotInCache(
	cache []models.Epoch,
	slot uint64,
) (models.Epoch, error) {
	if len(cache) == 0 {
		return models.Epoch{}, errEpochCacheEmpty
	}

	// Search newest-to-oldest so that if cache entries overlap
	// (e.g., after rollback/rebuild), we use the most recent epoch data.
	for _, ep := range slices.Backward(cache) {
		if ep.LengthInSlots == 0 {
			continue
		}
		epochEnd := ep.StartSlot + uint64(ep.LengthInSlots)
		if slot >= ep.StartSlot && slot < epochEnd {
			return ep, nil
		}
	}

	// Find the last epoch with a valid (non-zero) length for a
	// meaningful error message.
	var lastValidEnd uint64
	var hasValidEpoch bool
	for _, v := range slices.Backward(cache) {
		if v.LengthInSlots > 0 {
			lastValidEnd = v.StartSlot +
				uint64(v.LengthInSlots)
			hasValidEpoch = true
			break
		}
	}
	if !hasValidEpoch {
		return models.Epoch{}, fmt.Errorf(
			"slot %d not covered by any known epoch (cache has %d epochs, all with zero length)",
			slot,
			len(cache),
		)
	}
	return models.Epoch{}, fmt.Errorf(
		"slot %d not covered by any known epoch (cache has %d epochs, last ends at slot %d)",
		slot,
		len(cache),
		lastValidEnd,
	)
}

// OldestRequiredSnapshotEpoch returns the oldest pool-stake snapshot epoch that
// a currently queued/deferred header still needs for leader-eligibility
// validation, so snapshot pruning can retain it instead of removing it out from
// under the deferred header. It locks the deferred-header set and
// delegates to oldestRequiredSnapshotEpochLocked. Prefer
// PrunePoolSnapshotsWithRetentionFloor for the prune path, which holds the lock
// across both the floor read and the prune so admission cannot interleave; this
// public method exists for observation and tests.
func (ls *LedgerState) OldestRequiredSnapshotEpoch() (uint64, bool) {
	ls.deferredHeaderValidationMu.Lock()
	defer ls.deferredHeaderValidationMu.Unlock()
	return ls.oldestRequiredSnapshotEpochLocked()
}

// oldestRequiredSnapshotEpochLocked computes the retention floor with
// ls.deferredHeaderValidationMu already held. A header deferred at slot S
// validates its producer's leader eligibility against the mark snapshot for
// StakeSnapshotEpoch(epochOf(S)); the floor is the minimum of that quantity
// over every outstanding deferred header.
//
// Return contract:
//   - (_, false): no header is deferred, so the default retention window
//     applies and nothing extra is pinned.
//   - (0, true): at least one deferred slot cannot yet be mapped to an epoch
//     (its epoch cache entry has not been published, or its key is malformed).
//     We cannot name the snapshot epoch such a header will need, and once the
//     cache catches up leaderEligibilityStake WILL need it, so we retain ALL
//     pool snapshots (floor 0 prunes nothing) until every deferred slot is
//     mappable. Skipping the slot instead would let cleanup prune the snapshot
//     the header needs and drive it into a defer loop.
//   - (min, true): every deferred slot mapped; pin at the minimum required
//     snapshot epoch.
func (ls *LedgerState) oldestRequiredSnapshotEpochLocked() (uint64, bool) {
	if len(ls.deferredHeaderValidation) == 0 {
		return 0, false
	}
	// Capture one epoch-cache generation and resolve every deferred slot
	// against it. loadConsensusSnapshot returns whatever is published at each
	// call, so calling epochForSlot per key could mix generations across a
	// concurrent epoch-cache publication/rollback and compute the floor from an
	// incoherent mapping. One snapshot for the whole loop keeps the decision
	// coherent.
	cache := ls.loadConsensusSnapshot().epochCache
	var floor uint64
	have := false
	for key := range ls.deferredHeaderValidation {
		slot, err := slotFromHeaderValidationKey(key)
		if err != nil {
			// A key we cannot parse is a deferred header whose need we cannot
			// bound. Retain everything until it is gone rather than risk
			// pruning a snapshot it turns out to require.
			return 0, true
		}
		epoch, err := epochForSlotInCache(cache, slot)
		if err != nil {
			// The slot is not yet covered by the published epoch cache, so we
			// cannot name the snapshot epoch it needs. Retain ALL pool
			// snapshots until it becomes mappable (see the return contract):
			// pruning now would delete the snapshot leaderEligibilityStake
			// will read once the cache advances, looping the header on defer.
			return 0, true
		}
		snapshotEpoch := leaderStakeSnapshotEpochInCache(epoch.EpochId, cache)
		if !have || snapshotEpoch < floor {
			floor = snapshotEpoch
			have = true
		}
	}
	return floor, have
}

// PrunePoolSnapshotsWithRetentionFloor is the snapshot manager's retention
// guard (wired via Manager.SetPoolSnapshotRetentionGuard). Under the
// deferred-header lock it evicts abandoned headers and computes the retention
// floor as ONE atomic decision, RELEASES the lock, and only then runs the
// caller's pool-snapshot prune. The prune must NOT run under the lock: it opens
// the single sqlite write connection (SetMaxOpenConns(1)) via Transaction(true),
// and block apply holds that connection before taking this same mutex through
// takeDeferredHeaderValidation. Holding the mutex across prune therefore
// inverts the lock order (mutex→write-conn here vs. write-conn→mutex on apply)
// and deadlocks the node on the single write connection. Under
// the lock it, in order:
//
//  1. Evicts abandoned deferred headers that are beyond the rollback horizon
//     (tip minus the stability window). A canonical deferred header is consumed
//     when the cursor applies it, so one still present that deep is on a fork
//     chain selection can no longer re-adopt and would otherwise pin its
//     snapshot forever (finding 5). The horizon — rather than the bare tip — is
//     what makes eviction safe: eviction also drops the durable marker, and a
//     point evicted while still re-adoptable would apply with required == false
//     and skip its stateful header check. Eviction lets the floor rise; the
//     evicted markers' persisted rows are deleted after the lock is released
//     (best effort — they cannot affect a resolved header).
//  2. Computes the retention floor over the surviving deferred headers and
//     lowers defaultBefore (cleanup's currentEpoch-3 pool boundary) to it when
//     a header needs an older snapshot (or to 0 = retain everything while any
//     deferred slot is unmappable).
//  3. Clamps the boundary UP to minBefore, a hard backstop
//     (currentEpoch - poolSnapshotRetentionMaxDepth) that bounds how many
//     historical epochs the pin can ever hold, so a stuck header cannot pin
//     pool snapshots without limit (finding 5).
//
// The eviction+floor read is atomic (one lock hold), so `before` reflects a
// coherent view of the deferred set; a header admitted after the lock is
// released — during or after prune — cannot corrupt this invocation's boundary.
// A header admitted in that window that needs a below-floor snapshot is a
// deeply lagged header (its need is < defaultBefore = currentEpoch-3); this
// invocation may prune a snapshot it wants, but the retention floor is a
// lower-watermark that is RE-COMPUTED every cleanup pass, so the next pass pins
// at the lower floor and the header resolves then. This narrow re-admit window
// is accepted in exchange for never inverting the lock order; it
// replaces the prior design that held the lock across prune and deadlocked.
//
// prune must perform and COMMIT the pool-snapshot delete before returning; it
// must not touch ledger locks or the deferred set.
func (ls *LedgerState) PrunePoolSnapshotsWithRetentionFloor(
	defaultBefore uint64,
	minBefore uint64,
	prune func(before uint64) error,
) error {
	// Read BEFORE taking deferredHeaderValidationMu: both of these take
	// ls.RWMutex (calculateStabilityWindow reads ls.currentEra under RLock),
	// and block apply holds the ls lock before taking
	// deferredHeaderValidationMu via takeDeferredHeaderValidation. Taking
	// the ls lock under this mutex would invert that order.
	tipSlot := ls.loadTipSnapshot().currentTip.Point.Slot
	rollbackHorizon := ls.calculateStabilityWindow()
	var evicted []string
	var before uint64
	func() {
		ls.deferredHeaderValidationMu.Lock()
		defer ls.deferredHeaderValidationMu.Unlock()
		evicted = ls.evictStaleDeferredHeadersLocked(tipSlot, rollbackHorizon)
		before = defaultBefore
		if floor, ok := ls.oldestRequiredSnapshotEpochLocked(); ok &&
			floor < before {
			before = floor
		}
		if before < minBefore {
			before = minBefore
		}
	}()
	// Acquired LocalStateQuery points pin snapshots too, and unlike a deferred
	// header they cannot recover from a lost snapshot on a later pass: a query
	// against a point whose snapshot is gone simply fails. So their floor is
	// announced before the prune, under the pin registry's own lock, which is
	// what lets a concurrent Acquire either be retained or be refused cleanly
	// (see acquiredPointPins). Taken after deferredHeaderValidationMu is
	// released; the epoch cache is an atomic snapshot and takes no lock. One
	// cache generation for every pin keeps the floor coherent, as above.
	cache := ls.loadConsensusSnapshot().epochCache
	before = ls.capPoolSnapshotPruneBeforeWith(
		before, minBefore,
		func(slot uint64) (uint64, bool) {
			epoch, err := epochForSlotInCache(cache, slot)
			if err != nil {
				return 0, false
			}
			return epoch.EpochId, true
		},
		func(epoch uint64) uint64 {
			return leaderStakeSnapshotEpochInCache(epoch, cache)
		},
	)
	// Once an epoch has been empty the ledger epoch label stops advancing, so
	// the distribution leaders are elected by stays the one captured before the
	// gap however many epochs pass. It is not a deferred header's need and so
	// is exempt from the depth backstop: pruning it leaves every later block
	// without a leader distribution.
	if len(cache) > 0 &&
		ledgerEpochFromCache(cache) < cache[len(cache)-1].EpochId {
		if frozen := leaderStakeSnapshotEpochInCache(
			cache[len(cache)-1].EpochId+1, cache,
		); frozen < before {
			before = frozen
		}
	}
	// Prune runs with the mutex RELEASED: it opens the single sqlite write
	// connection, which block apply holds before taking this mutex, so running
	// it under the lock deadlocks. See the doc comment.
	err := prune(before)
	// Delete the evicted headers' persisted markers; deletePersistedDeferredMarkers
	// takes the deferred-header mutex only to test membership per key (releasing
	// it before each DB delete, for the same lock-order reason) so it can skip
	// any point re-deferred (and re-persisted) since eviction, keeping the
	// marker store free of dead markers without dropping a marker that now
	// backs a live pin. A restore failure for a point re-admitted during its
	// delete is a lost DURABLE pin: it is joined onto the prune result so the
	// retention guard's caller (cleanupOldSnapshots) surfaces the failed cleanup
	// rather than continuing with a marker a restart would miss.
	cleanupErr := ls.deletePersistedDeferredMarkers(evicted)
	return errors.Join(err, cleanupErr)
}

// slotFromHeaderValidationKey extracts the slot from a deferred-header map key,
// which headerValidationPointKey formats as "<slot>:<hex-hash>".
func slotFromHeaderValidationKey(key string) (uint64, error) {
	before, _, ok := strings.Cut(key, ":")
	if !ok {
		return 0, fmt.Errorf("malformed header validation key %q", key)
	}
	return strconv.ParseUint(before, 10, 64)
}

// ensureEpochForSlot advances the epoch cache until it covers the target
// slot, then returns the epoch. This handles the case where blockfetch
// delivers blocks past an epoch boundary before the ledger processing
// goroutine has run the full epoch rollover. The epoch nonce is computed
// from chain data (the last block before the boundary), which is available
// because blockfetch delivers blocks in order.
func (ls *LedgerState) ensureEpochForSlot(
	ctx context.Context,
	targetSlot uint64,
) (models.Epoch, error) {
	if epoch, err := ls.epochForSlot(targetSlot); err == nil {
		return epoch, nil
	}
	if err := ls.advanceEpochCacheToSlot(ctx, targetSlot); err != nil {
		return models.Epoch{}, fmt.Errorf("advance epoch cache: %w", err)
	}
	return ls.epochForSlot(targetSlot)
}

// advanceEpochCacheToSlot computes a same-era target epoch's parameters and
// nonce from chain data and appends it to the in-memory epoch cache. This is a
// lightweight alternative to the full processEpochRollover: it only populates
// the nonce and epoch boundaries needed for header verification, without
// running pparam updates, snapshot rotation, or DB writes.
func (ls *LedgerState) advanceEpochCacheToSlot(
	ctx context.Context,
	targetSlot uint64,
) error {
	// A rollback may drain the block pipeline while holding rollbackMutex.
	// Defer this forecast if the boundary is busy instead of waiting for it.
	if !ls.rollbackMutex.TryLock() {
		return errHeaderVerificationContextUnavailable
	}
	ls.RLock()
	snapshot := ls.loadConsensusSnapshot()
	rollbackSeq := ls.lastLocalRollbackSeq
	withdrawal := ls.chain.WithdrawalGeneration()
	ls.RUnlock()
	ls.rollbackMutex.Unlock()
	if snapshot == nil {
		return errors.New("epoch cache snapshot not yet published")
	}
	cache := snapshot.epochCache
	if len(cache) == 0 {
		return errors.New("epoch cache is empty")
	}
	lastEpoch := cache[len(cache)-1]
	targetEpoch, err := epochAtSlot(lastEpoch, targetSlot)
	if err != nil {
		return err
	}
	if targetEpoch.EpochId == lastEpoch.EpochId {
		return nil
	}
	if err := ls.validateEpochCacheForecastTo(
		lastEpoch,
		targetEpoch.EpochId,
		snapshot.currentEra.Id,
		snapshot.transitionInfo,
	); err != nil {
		return err
	}

	if lastEpoch.LengthInSlots == 0 {
		return errors.New("last epoch has zero length")
	}

	newStartSlot := targetEpoch.StartSlot

	// Compute epoch nonce (requires DB access, done outside lock)
	nonce, evolvingNonce, candidateNonce, labNonce, nonceErr := ls.computeEpochNonceForSlot(
		ctx,
		newStartSlot,
		lastEpoch,
	)
	// If a rollback holds the boundary, then give up before the drain, so that
	// a forecast that cannot publish does not wait for pins.
	if !ls.rollbackMutex.TryLock() {
		return errHeaderVerificationContextChanged
	}
	ls.rollbackMutex.Unlock()

	// Drain header pins before taking the ledger lock or rollbackMutex: a pin
	// holder can wait for a goroutine that waits for either.
	//
	// Fork candidate validation calls this with its metadata write transaction
	// open, and a pin holder can wait for a goroutine that needs that writer.
	// So it never waits for a pin: if one is held, it gives up, and the
	// candidate is dropped with no verdict on its headers.
	//
	// The deferred finish runs after every unlock below.
	var finishValidationTransition func()
	if forkCandidateValidationFrom(ctx) {
		finish, begun := ls.tryBeginTxValidationTransition()
		if !begun {
			return errHeaderVerificationContextUnavailable
		}
		finishValidationTransition = finish
	} else {
		finishValidationTransition = ls.beginTxValidationTransition()
	}
	defer finishValidationTransition()
	// The rollback boundary covers both raw-chain and ledger rewinds,
	// including the gap between their commits. Recheck both generations
	// while holding that boundary through publication: a same-epoch rollback
	// can change nonce inputs while leaving every cache-tail field unchanged.
	if !ls.rollbackMutex.TryLock() {
		return errHeaderVerificationContextChanged
	}
	ls.Lock()
	unlock := func() {
		ls.Unlock()
		ls.rollbackMutex.Unlock()
	}
	if ls.lastLocalRollbackSeq != rollbackSeq ||
		ls.chain.WithdrawalGeneration() != withdrawal {
		unlock()
		return errHeaderVerificationContextChanged
	}
	if nonceErr != nil {
		unlock()
		return fmt.Errorf(
			"compute epoch nonce for epoch %d: %w",
			targetEpoch.EpochId,
			nonceErr,
		)
	}

	newEpoch := models.Epoch{
		EpochId:             targetEpoch.EpochId,
		StartSlot:           newStartSlot,
		LengthInSlots:       lastEpoch.LengthInSlots,
		SlotLength:          lastEpoch.SlotLength,
		EraId:               lastEpoch.EraId,
		Nonce:               nonce,
		EvolvingNonce:       evolvingNonce,
		CandidateNonce:      candidateNonce,
		LastEpochBlockNonce: labNonce,
	}

	if len(ls.epochCache) == 0 {
		unlock()
		return nil
	}
	lastCached := ls.epochCache[len(ls.epochCache)-1]
	if lastCached.EpochId >= newEpoch.EpochId {
		// Another goroutine or ledger processing already advanced
		unlock()
		return nil
	}
	// Verify the base epoch we used for computation is still the cache
	// tail. An epoch rollover could have replaced it during computation.
	if lastCached.EpochId != lastEpoch.EpochId ||
		lastCached.StartSlot != lastEpoch.StartSlot ||
		lastCached.LengthInSlots != lastEpoch.LengthInSlots ||
		!bytes.Equal(lastCached.Nonce, lastEpoch.Nonce) {
		unlock()
		return nil
	}
	// TransitionInfo can become known without changing the cache tail while
	// nonce computation is in flight. Recheck under the writer lock so that
	// publication cannot race a newly-confirmed boundary and append a row with
	// the source era's parameters on the other side.
	if err := ls.validateEpochCacheForecastTo(
		lastCached,
		newEpoch.EpochId,
		ls.currentEra.Id,
		ls.transitionInfo,
	); err != nil {
		unlock()
		return err
	}
	newCache := make([]models.Epoch, len(ls.epochCache), len(ls.epochCache)+1)
	copy(newCache, ls.epochCache)
	ls.epochCache = append(newCache, newEpoch)
	ls.publishSnapshotsLocked()
	unlock()

	ls.config.Logger.Debug(
		"eagerly advanced epoch cache for header verification",
		"new_epoch", newEpoch.EpochId,
		"start_slot", newEpoch.StartSlot,
		"nonce", hex.EncodeToString(newEpoch.Nonce),
		"prev_epoch_id", lastEpoch.EpochId,
		"prev_epoch_nonce", hex.EncodeToString(lastEpoch.Nonce),
		"component", "ledger",
	)

	return nil
}

// validateEpochCacheForecast rejects an eager cache advance that would cross
// an era boundary. A configured TriggerAtEpoch is authoritative for the cache
// tail's era. Otherwise TransitionKnown applies only when the tail still
// belongs to the current era whose transition state was published.
func (ls *LedgerState) validateEpochCacheForecast(
	lastEpoch models.Epoch,
	currentEraID uint,
	transition hardfork.TransitionInfo,
) error {
	return ls.validateEpochCacheForecastTo(
		lastEpoch,
		lastEpoch.EpochId+1,
		currentEraID,
		transition,
	)
}

func (ls *LedgerState) validateEpochCacheForecastTo(
	lastEpoch models.Epoch,
	targetEpochID uint64,
	currentEraID uint,
	transition hardfork.TransitionInfo,
) error {
	nextEpochID := targetEpochID
	shape := ls.eraShape()
	if entry, ok := shape.EraForID(lastEpoch.EraId); ok &&
		entry.NextEraTrigger.Kind == hardfork.TriggerAtEpoch {
		if nextEpochID >= entry.NextEraTrigger.Epoch {
			return fmt.Errorf(
				"%w: cannot forecast epoch %d from era %d across configured hard-fork boundary at epoch %d",
				errEpochCacheForecastBoundary,
				nextEpochID,
				lastEpoch.EraId,
				entry.NextEraTrigger.Epoch,
			)
		}
		return nil
	}
	if lastEpoch.EraId != currentEraID ||
		transition.State != hardfork.TransitionKnown ||
		nextEpochID < transition.KnownEpoch {
		return nil
	}
	return fmt.Errorf(
		"%w: cannot forecast epoch %d from era %d across confirmed hard-fork boundary at epoch %d",
		errEpochCacheForecastBoundary,
		nextEpochID,
		lastEpoch.EraId,
		transition.KnownEpoch,
	)
}

// computeEpochNonceForSlot computes the epoch nonce, evolving nonce,
// and lastEpochBlockNonce for a new epoch starting at epochStartSlot. This
// mirrors CalculateEpochNonce but uses non-transactional DB lookups
// since we're not inside the ledger processing pipeline.
//
// Returns (epochNonce, evolvingNonce, candidateNonce, labNonce, error).
func (ls *LedgerState) computeEpochNonceForSlot(
	ctx context.Context,
	epochStartSlot uint64,
	prevEpoch models.Epoch,
) ([]byte, []byte, []byte, []byte, error) {
	if ls.config.CardanoNodeConfig == nil {
		return nil, nil, nil, nil, errors.New("CardanoNodeConfig is nil")
	}
	genesisHashHex := ls.config.CardanoNodeConfig.ShelleyGenesisHash
	if genesisHashHex == "" {
		return nil, nil, nil, nil, errors.New(
			"shelley genesis hash not available",
		)
	}
	genesisHash, err := hex.DecodeString(genesisHashHex)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf(
			"decode genesis hash: %w", err,
		)
	}

	// For the initial epoch (no nonce yet), the epoch/evolving/candidate nonces
	// are all the genesis nonce, and the carried lastEpochBlockNonce is Neutral
	// (nil): cardano-ledger initializes praosStateLastEpochBlockNonce to
	// NeutralNonce at genesis, so the first from-genesis boundary uses the
	// identity (eta = candidate ⭒ NeutralNonce = candidate). Do NOT seed this
	// with the genesis nonce. Mirrors CalculateEpochNonce; the Mithril
	// bootstrap path imports a non-nil lastEpochBlockNonce and never takes this
	// branch.
	if len(prevEpoch.Nonce) == 0 {
		return genesisHash, genesisHash, genesisHash, nil, nil
	}

	prevEvolvingNonce := prevEpoch.EvolvingNonce
	if len(prevEvolvingNonce) == 0 {
		prevEvolvingNonce = genesisHash
	}

	// The candidate nonce carries across epochs independently of the
	// evolving nonce. Fall back to genesis hash when not stored (e.g.,
	// epochs created before this field existed).
	prevCandidateNonce := prevEpoch.CandidateNonce
	if len(prevCandidateNonce) == 0 {
		prevCandidateNonce = genesisHash
	}

	computeStartSlot := prevEpoch.StartSlot
	computeEpochLength := uint64(prevEpoch.LengthInSlots)
	prevEpochEndSlot := prevEpoch.StartSlot +
		uint64(prevEpoch.LengthInSlots)
	// When resuming from a snapshot, prevEpoch can carry nonce state
	// already advanced to the imported tip slot. Continue from the next
	// slot in that case instead of replaying from epoch start.
	tipState := ls.loadTipSnapshot()
	currentTipSlot := tipState.currentTip.Point.Slot
	currentTipBlockNonce := tipState.currentTipBlockNonce
	if currentTipSlot >= prevEpoch.StartSlot &&
		currentTipSlot < prevEpochEndSlot &&
		len(prevEpoch.CandidateNonce) == 32 &&
		len(prevEpoch.EvolvingNonce) == 32 &&
		len(currentTipBlockNonce) == 32 &&
		bytes.Equal(prevEpoch.EvolvingNonce, currentTipBlockNonce) {
		if nextSlot := currentTipSlot + 1; nextSlot < prevEpochEndSlot {
			computeStartSlot = nextSlot
			computeEpochLength = prevEpochEndSlot - nextSlot
		} else {
			// Tip already at/after epoch end: no additional blocks to fold.
			computeEpochLength = 0
		}
	} else if len(prevEpoch.EvolvingNonce) == 32 {
		// Resume fallback: when epoch nonce state was checkpointed at an
		// earlier slot (snapshot import), detect that anchor by matching
		// block nonces in this epoch range. If found, continue from the
		// following slot instead of replaying from epoch start.
		// If no anchor is found, fall through to defaults (compute from
		// epoch start) — handles genesis sync gracefully.
		nonceRows, nonceErr := ls.blockNoncesInSlotRange(
			prevEpoch.StartSlot,
			prevEpochEndSlot,
			nil,
		)
		if nonceErr != nil {
			return nil, nil, nil, nil, fmt.Errorf(
				"fetch block nonces in epoch range: %w",
				nonceErr,
			)
		}
		for _, row := range nonceRows {
			if len(row.Nonce) == 32 &&
				bytes.Equal(prevEpoch.EvolvingNonce, row.Nonce) {
				if row.Slot+1 < prevEpochEndSlot {
					computeStartSlot = row.Slot + 1
					computeEpochLength = prevEpochEndSlot -
						computeStartSlot
				} else {
					computeEpochLength = 0
				}
				break
			}
		}
	}

	// Use prevEpoch.EraId so the candidate-freeze cutoff applies the
	// correct stability window for the source epoch's protocol family
	// (3k/f for TPraos, 4k/f for Praos).
	candidateNonce, evolvingNonce, err := ls.computeCandidateNonce(
		ctx,
		nil, // non-transactional
		prevEpoch.EraId,
		prevEvolvingNonce,
		prevCandidateNonce,
		computeStartSlot,
		computeEpochLength,
	)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf(
			"compute candidate nonce: %w", err,
		)
	}

	// The epoch nonce mixes the frozen candidate with the CARRIED
	// last-block-of-previous-epoch nonce (cardano-ledger
	// praosStateLastEpochBlockNonce), i.e. prevEpoch.LastEpochBlockNonce — NOT
	// the last block of the epoch being closed. This must match the rollover
	// path (CalculateEpochNonce);
	//   epochNonce(N+1) = candidateNonce(N) ⭒ prevEpoch(N).LastEpochBlockNonce
	labForEta := cloneNonce(prevEpoch.LastEpochBlockNonce)

	// The carried lab for the NEXT boundary is stored on the new epoch record:
	// prevHashToNonce(lastBlock.prevHash) = the PARENT hash of the last block of
	// the epoch being closed (a one-block Praos lag), NOT the last block's own
	// hash. See epochLabNonce.
	labNonceToSave, err := ls.epochLabNonce(
		ctx,
		nil,
		prevEpoch.StartSlot,
		prevEpochEndSlot,
		prevEpoch.LastEpochBlockNonce,
	)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	// The extraEntropy protocol parameter is the third term of the TICKN
	// assembly. This path runs before the rollover enacts the new epoch's
	// parameters, so the value is forecast the way cardano-ledger's TICKF
	// supplies it to TICKN. Mainnet set a non-neutral value for exactly one
	// epoch (259); everywhere else this resolves to NeutralNonce and leaves
	// the result unchanged.
	var extraEntropy []byte
	consensusState := ls.loadConsensusSnapshot()
	if epochStartSlot > prevEpochEndSlot ||
		ledgerEpochLagsCacheRow(consensusState, prevEpoch.EpochId) {
		// A jump over an empty epoch does not run NEWEPOCH, so no pending
		// parameter update is enacted. The row written at the jump target
		// leaves the ledger epoch label behind, so the epochs after it are
		// still non-successor signals and keep skipping NEWEPOCH. TICKN sees
		// the currently published ledger view rather than a chain of
		// per-epoch forecasts.
		if consensusState != nil {
			extraEntropy = epochengine.ExtraEntropyFromPParams(
				consensusState.currentPParams,
			)
		}
	} else {
		extraEntropy, err = ls.forecastExtraEntropyForEpoch(
			prevEpoch.EpochId+1,
			prevEpoch.EraId,
		)
		if err != nil {
			return nil, nil, nil, nil, err
		}
	}

	if len(labForEta) == 0 && len(extraEntropy) == 0 {
		// NeutralNonce is the identity element of ⭒:
		//   candidateNonce ⭒ NeutralNonce = candidateNonce
		ls.config.Logger.Debug(
			"computed epoch nonce for cache advance "+
				"(NeutralNonce, using candidateNonce)",
			"new_epoch_start_slot", epochStartSlot,
			"prev_epoch_id", prevEpoch.EpochId,
			"candidate_nonce",
			hex.EncodeToString(candidateNonce),
			"epoch_nonce",
			hex.EncodeToString(candidateNonce),
			"component", "ledger",
		)
		return candidateNonce, evolvingNonce, candidateNonce, labNonceToSave, nil
	}

	result, err := epochengine.AssembleEpochNonce(
		candidateNonce,
		labForEta,
		extraEntropy,
	)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf(
			"calculate epoch nonce: %w", err,
		)
	}

	ls.config.Logger.Debug(
		"computed epoch nonce for cache advance",
		"new_epoch_start_slot", epochStartSlot,
		"prev_epoch_id", prevEpoch.EpochId,
		"lab_for_eta",
		hex.EncodeToString(labForEta),
		"lab_nonce_to_save",
		hex.EncodeToString(labNonceToSave),
		"candidate_nonce", hex.EncodeToString(candidateNonce),
		"evolving_nonce", hex.EncodeToString(evolvingNonce),
		"epoch_nonce", hex.EncodeToString(result),
		"extra_entropy", hex.EncodeToString(extraEntropy),
		"component", "ledger",
	)

	return result, evolvingNonce, candidateNonce, labNonceToSave, nil
}

// ledgerEpochLagsCacheRow reports whether the epoch row epochID is a sparse
// jump target: the ledger epoch label reconstructed from the cache up to that
// row is older than the row, so NEWEPOCH did not run for it. A row absent from
// the cache reports false.
func ledgerEpochLagsCacheRow(
	consensusState *consensusSnapshot,
	epochID uint64,
) bool {
	if consensusState == nil {
		return false
	}
	cache := consensusState.epochCache
	idx := slices.IndexFunc(cache, func(e models.Epoch) bool {
		return e.EpochId == epochID
	})
	if idx < 0 {
		return false
	}
	end := idx + 1
	return ledgerEpochFromCache(cache[:end]) != epochID
}

// checkLeaderVRFOutput applies the leader rule to a header's VRF output. A
// post-quantum network's output is the 128-byte LaV output, which the
// 64-byte ECVRF rule rejects.
func checkLeaderVRFOutput(
	eligibility *consensus.LeaderEligibility,
	output []byte,
	pq *pqcrypto.Config,
) (bool, error) {
	if pq.Active() {
		return eligibility.CheckLaVOutput(output)
	}
	return eligibility.CheckVRFOutput(output)
}
