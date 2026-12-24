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
	"io"
	"strings"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"golang.org/x/crypto/blake2b"
)

// StakeGenesis commits to the genesis documents loaded from a locally
// selected Cardano configuration. The peer cannot choose the replay rules.
func StakeGenesis(cfg *cardano.CardanoNodeConfig) (stakeproof.Hash, error) {
	if cfg == nil || cfg.ShelleyGenesis() == nil ||
		cfg.ConwayGenesis() == nil ||
		cfg.ShelleyGenesisHash == "" ||
		cfg.ConwayGenesisHash == "" {
		return stakeproof.Hash{}, errors.New(
			"missing authenticated Conway genesis configuration",
		)
	}
	hashes := []string{
		cfg.ByronGenesisHash,
		cfg.ShelleyGenesisHash,
		cfg.AlonzoGenesisHash,
		cfg.ConwayGenesisHash,
	}
	return blake2b.Sum256([]byte(strings.Join(hashes, "/"))), nil
}

// WriteStakeContinuation exports a forward-only Conway checkpoint after
// the applied tip, including any transactions in the first block of the
// epoch. The digest must come from the authenticated ledger itself.
func (ls *LedgerState) WriteStakeContinuation(
	ctx context.Context,
	w io.Writer,
) (stakeproof.CompactReceipt, error) {
	var empty stakeproof.CompactReceipt
	cfg := ls.config.CardanoNodeConfig
	genesis, err := StakeGenesis(cfg)
	if err != nil {
		return empty, err
	}
	if ls.config.DelegatorInactivityEnabled ||
		ls.config.FullPotRewardsEnabled ||
		ls.config.PledgeLeverageEnabled ||
		ls.config.MinPoolMargin != 0 {
		return empty, errors.New(
			"continuous stake replay requires standard Conway rules",
		)
	}
	view, err := ls.AcquireQueryView(ctx, QueryPoint{})
	if err != nil {
		return empty, err
	}
	defer view.Close()
	txn := view.txn
	pin := ls.pinOf(txn)
	if pin == nil || len(pin.batches) != 0 {
		return empty, errors.New("missing committed stake view")
	}
	set, ok := pin.set.(interface {
		WriteStakeProjection(context.Context, io.Writer, uint64, uint64) error
	})
	if !ok {
		return empty, errors.New("stake projection unavailable")
	}
	db := ls.ledgerDBContext(ctx)
	epoch, err := db.GetLatestEpoch(txn)
	if err != nil {
		return empty, err
	}
	if epoch == nil || epoch.EpochId < 2 || epoch.EraId != gledger.EraIdConway {
		return empty, errors.New(
			"expected a Conway epoch with three reward snapshots",
		)
	}
	tip, err := db.GetTip(txn)
	if err != nil {
		return empty, err
	}
	if len(tip.Point.Hash) != 32 {
		return empty, stakeproof.ErrInvalid
	}
	at := stakeproof.CompactPoint{
		Point: stakeproof.Point{
			Target: epoch.EpochId + 1,
			Slot:   tip.Point.Slot,
			Header: stakeproof.Hash(tip.Point.Hash),
		},
		Start:   epoch.StartSlot,
		Length:  uint64(epoch.LengthInSlots),
		Network: cfg.ShelleyGenesis().NetworkMagic,
	}
	// Unlike a single mark, a continuation cannot reconstruct a missing
	// reward basis from old blocks once the rollback journal is gone.
	pending, err := db.GetSyncState(
		epochengine.RewardStakeInputsPendingKey,
		txn,
	)
	if err != nil {
		return empty, err
	}
	if pending != "" {
		return empty, errors.New("reward stake inputs still pending")
	}
	for i := range uint64(3) {
		id := epoch.EpochId - i
		snap, err := db.GetRewardSnapshot(id, "mark", txn)
		if err != nil {
			return empty, err
		}
		if snap == nil || !snap.Authoritative || snap.Epoch != id {
			return empty, fmt.Errorf(
				"missing authoritative reward snapshot %d",
				id,
			)
		}
	}
	block, err := lookupBlockBeforeSlot(ctx, ls.db, txn, at.Slot+1)
	if err != nil {
		return empty, err
	}
	if block.Number != tip.BlockNumber ||
		!bytes.Equal(block.Hash, tip.Point.Hash) ||
		len(block.PrevHash) != 32 {
		return empty, errors.New("missing applied Conway tip metadata")
	}
	s := stakeproof.Continuation{At: at, Genesis: genesis, Tip: anchorOf(block)}
	// A late first block can cause RUPD to repeat the previous round.
	// The epoch engine checks the first slot and whether the preceding
	// epoch had any block. The tip alone cannot answer either query.
	first, err := db.RetainedFirstBlockAtOrAfterSlot(at.Start, txn)
	if err != nil {
		return empty, err
	}
	if len(first.Hash) != 32 || len(first.PrevHash) != 32 {
		return empty, stakeproof.ErrInvalid
	}
	s.First = anchorOf(first)
	prev, err := lookupBlockBeforeSlot(ctx, ls.db, txn, at.Start)
	if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
		return empty, err
	}
	if err == nil && at.Start-prev.Slot <= at.Length {
		if len(prev.Hash) != 32 || len(prev.PrevHash) != 32 {
			return empty, stakeproof.ErrInvalid
		}
		s.Previous = anchorOf(prev)
	}
	// At a mid-epoch bootstrap the frozen candidate can precede the
	// applied tip. Later checkpoints sit at the first crossing block.
	window := ls.nonceStabilityWindow(epoch.EraId)
	if at.Length > window {
		cutoff := at.Start + at.Length - window
		if at.Slot >= cutoff {
			b, err := lookupBlockBeforeSlot(ctx, ls.db, txn, cutoff)
			if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
				return empty, err
			}
			if err == nil && b.Slot >= at.Start {
				if len(b.Hash) != 32 || len(b.PrevHash) != 32 {
					return empty, stakeproof.ErrInvalid
				}
				s.Frozen = anchorOf(b)
			}
		}
	}
	return stakeproof.WriteContinuation(w, s, func(out io.Writer) error {
		return set.WriteStakeProjection(ctx, out, at.Target-3, at.Start)
	})
}

func anchorOf(b models.Block) stakeproof.Anchor {
	return stakeproof.Anchor{
		Slot:   b.Slot,
		Number: b.Number,
		Header: stakeproof.Hash(b.Hash),
		Parent: stakeproof.Hash(b.PrevHash),
	}
}

// NewStakeReplay opens an isolated verifier with the ordinary ledger
// apply path. No live services, chain recovery or background precompute
// can run against a projection that has no historical block bodies.
func NewStakeReplay(
	ctx context.Context,
	cfg LedgerStateConfig,
) (*LedgerState, error) {
	if !cfg.ManualBlockProcessing || !cfg.TrustedReplay ||
		cfg.EventBus != nil ||
		cfg.ValidateHistorical ||
		cfg.VerifyReplayHeaders {
		return nil, errors.New(
			"stake replay requires an offline trusted ledger",
		)
	}
	ls, err := NewLedgerState(cfg)
	if err != nil {
		return nil, err
	}
	if err = ls.prepareStakeReplay(ctx); err != nil {
		closeErr := ls.Close() //nolint:contextcheck // Shutdown must finish even on cancellation.
		return nil, errors.Join(err, closeErr)
	}
	return ls, nil
}

func (ls *LedgerState) prepareStakeReplay(ctx context.Context) error {
	if err := ls.verifyGovernancePurposeRoots(ctx); err != nil {
		return err
	}
	if err := ls.PrepareEpochCacheForStartup(ctx); err != nil {
		return err
	}
	ls.ctx = ctx
	if err := ls.loadPParams(); err != nil {
		return err
	}
	ls.reconstructTransitionInfo()
	if err := ls.loadTip(ctx); err != nil {
		return err
	}
	if len(ls.currentTipBlockNonce) != 32 {
		return errors.New("missing stake checkpoint tip nonce")
	}
	mgr := snapshot.NewManager(ls.LedgerDB(), nil, ls.config.Logger)
	ls.SetEpochBoundarySnapshotStakeHook(
		func(txn ledgerdb.Txn, e event.EpochTransitionEvent) error {
			return mgr.ComputeEpochBoundarySnapshot(ctx, txn, e)
		},
	)
	ls.SetCurrentBoundarySPOStakeHook(
		func(txn ledgerdb.Txn, e event.EpochTransitionEvent, era uint) ([]*models.PoolStakeSnapshot, error) {
			return mgr.CurrentBoundarySPOStakeRows(ctx, txn, e, era)
		},
	)
	ls.SetEpochBoundarySnapshotHook(
		func(txn ledgerdb.Txn, e event.EpochTransitionEvent) error {
			return mgr.CaptureEpochBoundarySnapshot(ctx, txn, e)
		},
	)
	return ls.config.ChainManager.SetLedger(ls)
}
