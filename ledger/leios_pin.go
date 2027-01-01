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
	"math"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/leiosdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// ImmutableTipSource reports the selected chain's immutable point. LedgerState
// is the production source: its point is k blocks behind the applied tip.
type ImmutableTipSource interface {
	ImmutablePoint(ctx context.Context) (ocommon.Point, bool, error)
}

// SetImmutableTipSource replaces the source AdvanceLeiosPins reads the
// immutable point from. A nil source restores the ledger's own.
func (ls *LedgerState) SetImmutableTipSource(src ImmutableTipSource) {
	ls.leiosPinMu.Lock()
	defer ls.leiosPinMu.Unlock()
	ls.leiosImmutableTip = src
}

func (ls *LedgerState) immutableTipSource() ImmutableTipSource {
	if ls.leiosImmutableTip != nil {
		return ls.leiosImmutableTip
	}
	return ls
}

// leiosPinRepairPerPass bounds how many content-pending pins one walk tries
// to repair, so a peerless node cannot stall collection behind fetch waits.
const leiosPinRepairPerPass = 4

// leiosPinRepairTimeout bounds one repair fetch.
const leiosPinRepairTimeout = 20 * time.Second

// AdvanceLeiosPins pins into the Leios store's immutable partition the
// endorser blocks certified by ranking blocks up to the immutable point. It
// walks the primary chain from the stored pin watermark, so certification is
// derived from the chain itself and a rollback leaves nothing to clear.
// Pinning a certification whose content is missing records a content-pending
// pin and is never an error: it must not hold up promotion, and the content
// is repaired from the in-memory cache or the backfiller on later passes.
//
// It is safe to call at any time and from several goroutines; each call
// resumes from the watermark. A crash after any pin and before the watermark
// advances repeats that pin, which is idempotent.
func (ls *LedgerState) AdvanceLeiosPins(ctx context.Context) error {
	ls.leiosPinMu.Lock()
	defer ls.leiosPinMu.Unlock()
	if ls.db == nil {
		return errors.New("advance Leios pins: database unavailable")
	}
	store, err := ls.db.LeiosDB()
	if err != nil {
		return fmt.Errorf("advance Leios pins: %w", err)
	}
	immutable, found, err := ls.immutableTipSource().ImmutablePoint(ctx)
	if err != nil {
		return fmt.Errorf("advance Leios pins: immutable point: %w", err)
	}
	if !found {
		return nil
	}
	wm, err := store.Watermarks()
	if err != nil {
		return fmt.Errorf("advance Leios pins: %w", err)
	}
	if wm.PinnedThroughSet && !isOriginRef(wm.PinnedThrough) {
		// The immutable point is derived from the applied tip, so an
		// ordinary rollback lowers it while the pinned blocks are still on
		// the chain. Those pins stay: only a chain that no longer contains
		// the pinned-through block was truncated below the watermark, as when
		// a crash fell between the truncation's commit and the pin rollback,
		// or a restored LeiosDB is ahead of a chain that took another fork.
		// A watermark at the immutable slot is included: a different block at
		// that slot is a removed one, and the walk cannot start from it.
		onChain, err := ls.leiosPinnedThroughOnChain(ctx, wm.PinnedThrough)
		if err != nil {
			return fmt.Errorf("advance Leios pins: %w", err)
		}
		switch {
		case onChain && wm.PinnedThrough.Slot >= immutable.Slot:
			ls.repairPendingLeiosPins(ctx, store)
			return nil
		case !onChain:
			if err := ls.reconcileLeiosPins(
				ctx, store, wm.PinnedThrough, immutable,
			); err != nil {
				return fmt.Errorf("advance Leios pins: reconcile: %w", err)
			}
			if wm, err = store.Watermarks(); err != nil {
				return fmt.Errorf("advance Leios pins: %w", err)
			}
		}
	}
	ls.repairPendingLeiosPins(ctx, store)
	if wm.PinnedThroughSet &&
		wm.PinnedThrough.Slot == immutable.Slot &&
		bytes.Equal(wm.PinnedThrough.Hash, immutable.Hash) {
		return nil
	}
	err = ls.walkLeiosPins(ctx, store, wm, immutable)
	if !errors.Is(err, types.ErrHistoryExpired) {
		return err
	}
	// History expiry removed blocks the walk had still to visit. Their
	// certifications can no longer be resolved, so the walk resumes at the
	// oldest block whose certification still can.
	floor, ferr := ls.leiosPinReconcileTarget(
		ctx, store, immutable, wm.PinnedThrough.Slot,
	)
	if ferr != nil {
		return fmt.Errorf("advance Leios pins: retained history: %w", ferr)
	}
	if floor.Slot <= wm.PinnedThrough.Slot {
		return err
	}
	if err := store.AdvancePinnedThrough(floor); err != nil {
		return fmt.Errorf("advance Leios pins: %w", err)
	}
	if wm, err = store.Watermarks(); err != nil {
		return fmt.Errorf("advance Leios pins: %w", err)
	}
	return ls.walkLeiosPins(ctx, store, wm, immutable)
}

func isOriginRef(ref leiosdb.Ref) bool {
	return ref.Slot == 0 && len(ref.Hash) == 0
}

// reconcileLeiosPins rolls the pins back to a point on the primary chain at or
// below its fork from the chain the off-chain pin watermark was walked on, so
// the next walk pins every certification of the current chain that the old
// walk did not.
//
// The immutable point is not such a point. The current chain can certify,
// below it, an endorser block the old chain did not, or certified with a block
// whose pin the rollback removes. Starting the walk at the immutable point
// would never pin those, and the collection bound, which follows the pin
// watermark, would then delete their content.
//
// The target is found by leiosPinReconcileTarget, at or below the off-chain
// watermark's slot unless it is the retained-history boundary.
func (ls *LedgerState) reconcileLeiosPins(
	ctx context.Context,
	store leiosdb.Store,
	through leiosdb.Ref,
	immutable ocommon.Point,
) error {
	target, err := ls.leiosPinReconcileTarget(
		ctx, store, immutable, through.Slot,
	)
	if err != nil {
		return err
	}
	if _, err := store.RollbackPins(target); err != nil {
		return err
	}
	// RollbackPins only lowers the watermark, so a retained-history boundary
	// above the off-chain watermark would leave the walk starting from a
	// block the chain rejects.
	if target.Slot > through.Slot {
		return store.AdvancePinnedThrough(target)
	}
	return nil
}

// leiosPinReconcileTarget walks the primary chain back from the immutable
// point to a block the pin walk can safely start after.
//
// It stops at the announcing block of the newest certification whose
// endorser block is pinned by a certifier of that same announcer, with the
// announcer at or below maxSlot: that pin was made by a walk along a chain
// containing the announcer, and so every certification before it. A pin is
// keyed only by the endorser block, which another fork can announce at the
// same slot, so a pin naming a certifier of another announcer proves nothing
// about this chain. A pin with no recorded certifier comes from the migration,
// which pinned only certifications of this node's chain below its immutable
// point. Rolling back to the announcer rather than to the certifier lets the
// walk re-pin it even when the pin named another child of the same announcer.
//
// History expiry ends the walk: at the oldest block whose parent is expired,
// whose own certification can no longer be resolved, the target is that
// block. Reaching the chain's beginning, the target is the origin.
func (ls *LedgerState) leiosPinReconcileTarget(
	ctx context.Context,
	store leiosdb.Store,
	immutable ocommon.Point,
	maxSlot uint64,
) (leiosdb.Ref, error) {
	primary := ls.Chain()
	if primary == nil {
		return leiosdb.Ref{}, errors.New("primary chain is nil")
	}
	blk, err := primary.BlockByPoint(ctx, immutable, nil)
	if err != nil {
		return leiosdb.Ref{}, fmt.Errorf(
			"read immutable block at slot %d: %w", immutable.Slot, err,
		)
	}
	for {
		if err := ctx.Err(); err != nil {
			return leiosdb.Ref{}, err
		}
		decoded, err := blk.Decode()
		if err != nil {
			return leiosdb.Ref{}, fmt.Errorf(
				"decode block at slot %d: %w", blk.Slot, err,
			)
		}
		ebHash, ebSlot, referenced, err := ls.leiosEndorserBlockForApply(
			ctx, decoded,
		)
		if errors.Is(err, types.ErrHistoryExpired) {
			return leiosdb.Ref{Slot: blk.Slot, Hash: blk.Hash}, nil
		}
		if err != nil {
			return leiosdb.Ref{}, fmt.Errorf(
				"resolve certification at slot %d: %w", blk.Slot, err,
			)
		}
		if referenced && ebSlot <= maxSlot {
			covered, err := ls.leiosPinCoversAnnouncer(
				ctx, store, leiosdb.Ref{Slot: ebSlot, Hash: ebHash.Bytes()}, blk,
			)
			if err != nil {
				return leiosdb.Ref{}, err
			}
			if covered {
				return leiosdb.Ref{Slot: ebSlot, Hash: blk.PrevHash}, nil
			}
		}
		if len(blk.PrevHash) == 0 {
			return leiosdb.Ref{}, nil
		}
		parent, err := ls.BlockByHash(ctx, blk.PrevHash)
		if errors.Is(err, models.ErrBlockNotFound) {
			return leiosdb.Ref{}, nil
		}
		if errors.Is(err, types.ErrHistoryExpired) {
			return leiosdb.Ref{Slot: blk.Slot, Hash: blk.Hash}, nil
		}
		if err != nil {
			return leiosdb.Ref{}, fmt.Errorf(
				"read parent of block at slot %d: %w", blk.Slot, err,
			)
		}
		blk = parent
	}
}

// leiosPinCoversAnnouncer reports whether the endorser block certified by
// certifier is pinned with a certifier that is a child of certifier's parent,
// the announcing block, or with no recorded certifier.
func (ls *LedgerState) leiosPinCoversAnnouncer(
	ctx context.Context,
	store leiosdb.Store,
	eb leiosdb.Ref,
	certifier models.Block,
) (bool, error) {
	pinnedBy, pinned, err := store.PinCertifier(eb)
	if err != nil || !pinned {
		return false, err
	}
	if isOriginRef(pinnedBy) ||
		(pinnedBy.Slot == certifier.Slot &&
			bytes.Equal(pinnedBy.Hash, certifier.Hash)) {
		return true, nil
	}
	other, err := ls.BlockByHash(ctx, pinnedBy.Hash)
	if errors.Is(err, models.ErrBlockNotFound) ||
		errors.Is(err, types.ErrHistoryExpired) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf(
			"read certifier of pin at slot %d: %w", eb.Slot, err,
		)
	}
	return other.Slot == pinnedBy.Slot &&
		bytes.Equal(other.PrevHash, certifier.PrevHash), nil
}

// leiosPinnedThroughOnChain reports whether the pin watermark's ranking block
// is on the primary chain. Membership is read from retained metadata, so a
// watermark block whose history expired is still on the chain.
func (ls *LedgerState) leiosPinnedThroughOnChain(
	ctx context.Context,
	through leiosdb.Ref,
) (bool, error) {
	primary := ls.Chain()
	if primary == nil {
		return false, errors.New("primary chain is nil")
	}
	held, settled := ls.holdsPointSettled(
		ctx, ocommon.NewPoint(through.Slot, through.Hash),
	)
	if !settled {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return false, errors.New(
			"pin watermark's chain membership changed during the read",
		)
	}
	return held, nil
}

func (ls *LedgerState) walkLeiosPins(
	ctx context.Context,
	store leiosdb.Store,
	wm leiosdb.Watermarks,
	immutable ocommon.Point,
) error {
	primary := ls.Chain()
	if primary == nil {
		return errors.New("advance Leios pins: primary chain is nil")
	}
	start := ocommon.NewPoint(0, nil)
	if wm.PinnedThroughSet {
		start = ocommon.NewPoint(wm.PinnedThrough.Slot, wm.PinnedThrough.Hash)
	}
	it, err := primary.FromPointContext(ctx, start, false)
	if err != nil {
		return fmt.Errorf(
			"advance Leios pins: iterate from %d: %w",
			start.Slot,
			err,
		)
	}
	defer it.Cancel()
	var last *leiosdb.Ref
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		res, err := it.Next(false)
		if errors.Is(err, chain.ErrIteratorChainTip) {
			break
		}
		if err != nil {
			return fmt.Errorf("advance Leios pins: next block: %w", err)
		}
		if res.Rollback {
			return errors.New(
				"advance Leios pins: chain rolled back during the walk",
			)
		}
		if res.Block.Slot > immutable.Slot {
			break
		}
		blk, err := res.Block.Decode()
		if err != nil {
			return fmt.Errorf(
				"advance Leios pins: decode block at slot %d: %w",
				res.Block.Slot, err,
			)
		}
		certifier := leiosdb.Ref{Slot: res.Block.Slot, Hash: res.Block.Hash}
		ebHash, ebSlot, referenced, err := ls.leiosEndorserBlockForApply(
			ctx,
			blk,
		)
		if err != nil {
			return fmt.Errorf(
				"advance Leios pins: resolve certification at slot %d: %w",
				res.Block.Slot, err,
			)
		}
		if referenced {
			if err := ls.pinLeiosEndorserBlock(
				ctx, store, ebHash, ebSlot, certifier,
			); err != nil {
				return err
			}
			if err := store.AdvancePinnedThrough(certifier); err != nil {
				return fmt.Errorf("advance Leios pins: %w", err)
			}
		}
		last = &certifier
		if res.Block.Slot == immutable.Slot &&
			bytes.Equal(res.Block.Hash, immutable.Hash) {
			break
		}
	}
	if last == nil {
		return nil
	}
	if err := store.AdvancePinnedThrough(*last); err != nil {
		return fmt.Errorf("advance Leios pins: %w", err)
	}
	return nil
}

func (ls *LedgerState) pinLeiosEndorserBlock(
	ctx context.Context,
	store leiosdb.Store,
	ebHash lcommon.Blake2b256,
	ebSlot uint64,
	certifier leiosdb.Ref,
) error {
	ref := leiosdb.Ref{Slot: ebSlot, Hash: ebHash.Bytes()}
	res, err := store.Pin(ref, certifier)
	if err != nil {
		return fmt.Errorf("pin endorser block at slot %d: %w", ebSlot, err)
	}
	if !res.ContentPending {
		return nil
	}
	if ls.metrics.leiosPinsContentPending != nil {
		ls.metrics.leiosPinsContentPending.Inc()
	}
	ls.config.Logger.Warn(
		"pinned certified Leios endorser block without its content",
		"component", "ledger",
		"eb_slot", ebSlot,
		"certifier_slot", certifier.Slot,
	)
	ls.repairLeiosPin(
		ctx,
		store,
		leiosdb.PendingPin{EB: ref, Certifier: certifier},
		false,
	)
	return nil
}

// repairPendingLeiosPins tries to supply the content of pins recorded without
// it, a few per pass.
func (ls *LedgerState) repairPendingLeiosPins(
	ctx context.Context,
	store leiosdb.Store,
) {
	pending, err := store.PendingPins()
	if err != nil {
		ls.config.Logger.Warn(
			"failed to list content-pending Leios pins",
			"component", "ledger",
			"error", err,
		)
		return
	}
	if len(pending) == 0 {
		return
	}
	// The list is in slot order, so a fixed starting point would offer the
	// same leading pins every pass while they stay unavailable. Resume after
	// the last one visited and wrap around.
	start := max(slices.IndexFunc(pending, func(p leiosdb.PendingPin) bool {
		return leiosRefAfter(p.EB, ls.leiosPinRepairCursor)
	}), 0)
	for k := 0; k < min(len(pending), leiosPinRepairPerPass); k++ {
		if ctx.Err() != nil {
			return
		}
		p := pending[(start+k)%len(pending)]
		ls.leiosPinRepairCursor = p.EB
		ls.repairLeiosPin(ctx, store, p, true)
	}
}

// leiosRefAfter orders references the way the store lists them: by slot, then
// by hash.
func leiosRefAfter(a, b leiosdb.Ref) bool {
	if a.Slot != b.Slot {
		return a.Slot > b.Slot
	}
	return bytes.Compare(a.Hash, b.Hash) > 0
}

// repairLeiosPin stores the content of a pinned endorser block from the
// transaction list the ledger applied, then from the in-memory cache and,
// when allowFetch is set, from the backfiller. Failure leaves the pin pending
// for a later pass.
func (ls *LedgerState) repairLeiosPin(
	ctx context.Context,
	store leiosdb.Store,
	pin leiosdb.PendingPin,
	allowFetch bool,
) {
	ref := pin.EB
	if ls.repairLeiosPinFromBacking(store, ref) {
		return
	}
	data := ls.config.EndorserBlockDataProvider
	if data == nil {
		return
	}
	manifest, txs, ok := data(ref.Hash, ref.Slot)
	if !ok && allowFetch && ls.config.EndorserBlockFetcher != nil {
		fetchCtx, cancel := context.WithTimeout(ctx, leiosPinRepairTimeout)
		err := ls.config.EndorserBlockFetcher(
			WithCertifyingBlock(
				fetchCtx,
				ocommon.NewPoint(pin.Certifier.Slot, pin.Certifier.Hash),
			),
			ref.Slot,
			ref.Hash,
		)
		cancel()
		if err == nil {
			manifest, txs, ok = data(ref.Hash, ref.Slot)
		}
	}
	if !ok || !bytes.Equal(lcommon.Blake2b256Hash(manifest).Bytes(), ref.Hash) {
		return
	}
	if txs == nil {
		txs = []cbor.RawMessage{}
	}
	if err := store.PutVolatile(
		ref, leiosdb.Content{Manifest: manifest, Txs: txs},
	); err != nil {
		ls.config.Logger.Warn(
			"failed to repair content-pending Leios pin",
			"component", "ledger",
			"eb_slot", ref.Slot,
			"error", err,
		)
	}
}

// repairLeiosPinFromBacking rebuilds a missing manifest from the transaction
// list the ledger stored as the endorser block's offset backing. A manifest is
// its transaction references, each the hash and size of one listed
// transaction, and it is content-addressed, so a rebuilt manifest is stored
// only when it hashes to the endorser block's hash: one encoded differently
// from the original, or a list that is not the block's, repairs nothing.
func (ls *LedgerState) repairLeiosPinFromBacking(
	store leiosdb.Store,
	ref leiosdb.Ref,
) bool {
	txs, err := ls.db.GetLeiosEBBackingTxs(ref.Hash, ref.Slot)
	if err != nil || len(txs) == 0 {
		return false
	}
	refs := make([]lcommon.LeiosTransactionReference, len(txs))
	for i, tx := range txs {
		if uint64(len(tx)) > math.MaxUint32 {
			return false
		}
		refs[i] = lcommon.LeiosTransactionReference{
			TransactionHash: lcommon.Blake2b256Hash(tx),
			TransactionSize: uint32(len(tx)), // #nosec G115 -- bounded above
		}
	}
	manifest, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: refs,
	}.MarshalCBOR()
	if err != nil ||
		!bytes.Equal(lcommon.Blake2b256Hash(manifest).Bytes(), ref.Hash) {
		return false
	}
	// A nil transaction list writes only the manifest; the list is already
	// stored as the backing.
	if err := store.PutVolatile(
		ref, leiosdb.Content{Manifest: manifest},
	); err != nil {
		ls.config.Logger.Warn(
			"failed to repair content-pending Leios pin from its applied transactions",
			"component", "ledger",
			"eb_slot", ref.Slot,
			"error", err,
		)
		return false
	}
	return true
}

// MigrateLeiosStore moves the endorser-block records of the shared blob store
// into the Leios store, deriving certification of records no marker covers
// from the primary chain. It is a no-op once the migration has finished.
func (ls *LedgerState) MigrateLeiosStore(ctx context.Context) error {
	if ls.db == nil {
		return errors.New("migrate Leios store: database unavailable")
	}
	opts := database.LeiosMigrationOptions{
		CertifiedByChain: ls.leiosCertifiedByChain,
	}
	store, err := ls.db.LeiosDB()
	if err != nil {
		return fmt.Errorf("migrate Leios store: %w", err)
	}
	state, err := store.MigrationState()
	if err != nil {
		return fmt.Errorf("migrate Leios store: %w", err)
	}
	// A finished migration reads nothing from the chain. An unfinished one
	// treats an immutable point it cannot read as unknown, which keeps every
	// legacy record volatile for the pin walk to decide, rather than failing
	// startup.
	if state != leiosdb.MigrationDone {
		point, found, err := ls.immutableTipSource().ImmutablePoint(ctx)
		switch {
		case err != nil:
			ls.config.Logger.Warn(
				"Leios store migration continues without an immutable point",
				"component", "ledger",
				"error", err,
			)
		case found:
			opts.ImmutablePoint = leiosdb.Ref{
				Slot: point.Slot,
				Hash: point.Hash,
			}
			opts.ImmutableKnown = true
		}
	}
	res, err := ls.db.MigrateLeiosStore(ctx, opts)
	if err != nil {
		return fmt.Errorf("migrate Leios store: %w", err)
	}
	if !res.AlreadyDone {
		ls.config.Logger.Info(
			"migrated Leios endorser blocks to the Leios store",
			"component", "ledger",
			"volatile", res.Volatile,
			"pinned", res.Pinned,
			"dropped", res.Dropped,
			"malformed", res.Malformed,
			"deleted_keys", res.Deleted,
		)
	}
	return nil
}

// leiosCertifiedByChain reports whether the primary chain holds the ranking
// block that certifies the endorser block occurrence: the block announcing it
// at the occurrence's slot, followed by a certifying child.
func (ls *LedgerState) leiosCertifiedByChain(
	ctx context.Context,
	eb leiosdb.Ref,
) (leiosdb.Ref, bool, error) {
	primary := ls.Chain()
	if primary == nil {
		return leiosdb.Ref{}, false, errors.New("primary chain is nil")
	}
	announcer, err := primary.BlockBeforeSlot(ctx, eb.Slot+1)
	if errors.Is(err, chain.ErrNoBlockBeforeSlot) {
		return leiosdb.Ref{}, false, nil
	}
	if err != nil {
		return leiosdb.Ref{}, false, err
	}
	if announcer.Slot != eb.Slot {
		return leiosdb.Ref{}, false, nil
	}
	announced, ok := leiosAnnouncementFromBlockCbor(announcer.Cbor)
	if !ok || !bytes.Equal(announced.Bytes(), eb.Hash) {
		return leiosdb.Ref{}, false, nil
	}
	it, err := primary.FromPointContext(
		ctx, ocommon.NewPoint(announcer.Slot, announcer.Hash), false,
	)
	if err != nil {
		return leiosdb.Ref{}, false, err
	}
	defer it.Cancel()
	res, err := it.Next(false)
	if errors.Is(err, chain.ErrIteratorChainTip) {
		return leiosdb.Ref{}, false, nil
	}
	if err != nil {
		return leiosdb.Ref{}, false, err
	}
	child, err := res.Block.Decode()
	if err != nil {
		return leiosdb.Ref{}, false, err
	}
	_, _, referenced, err := ls.leiosEndorserBlockForApply(ctx, child)
	if err != nil || !referenced {
		return leiosdb.Ref{}, false, err
	}
	return leiosdb.Ref{Slot: res.Block.Slot, Hash: res.Block.Hash}, true, nil
}
