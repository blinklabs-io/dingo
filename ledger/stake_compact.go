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
	"io"
	"slices"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
)

// WriteCompactStakeCheckpoint exports one consistent Conway view for
// stakeproof.VerifyCompact. Discard partial output when the export fails.
func (ls *LedgerState) WriteCompactStakeCheckpoint(
	ctx context.Context,
	w io.Writer,
) (stakeproof.CompactPoint, stakeproof.Hash, error) {
	var empty stakeproof.CompactPoint
	cfg := ls.config.CardanoNodeConfig
	if cfg == nil || cfg.ShelleyGenesis() == nil ||
		ls.config.DelegatorInactivityEnabled ||
		ls.config.PledgeLeverageEnabled ||
		ls.config.FullPotRewardsEnabled ||
		ls.config.MinPoolMargin != 0 {
		return empty, stakeproof.Hash{}, errors.New(
			"compact stake export requires standard Conway rules",
		)
	}
	view, err := ls.AcquireQueryView(ctx, QueryPoint{})
	if err != nil {
		return empty, stakeproof.Hash{}, err
	}
	defer view.Close()
	src, err := ls.compactStakeSource(
		ctx,
		view,
		cfg.ShelleyGenesis().NetworkMagic,
	)
	if err != nil {
		return empty, stakeproof.Hash{}, err
	}
	digest, err := stakeproof.WriteCompactCheckpoint(w, src)
	if err != nil {
		return empty, stakeproof.Hash{}, err
	}
	return src.Basis.At, digest, nil
}

func (ls *LedgerState) compactStakeSource(
	ctx context.Context,
	view *QueryView,
	network uint32,
) (stakeproof.CompactSource, error) {
	var src stakeproof.CompactSource
	txn := view.txn
	db := ls.ledgerDBContext(ctx)
	set, ok := ls.readSet(txn).(stakeProjectionSet)
	if !ok || ls.pinOf(txn) == nil {
		return src, errors.New("missing pinned stake view")
	}
	epoch, err := db.GetLatestEpoch(txn)
	if err != nil {
		return src, err
	}
	if epoch == nil || epoch.EraId != gledger.EraIdConway {
		return src, errors.New("compact stake export requires a Conway epoch")
	}
	tip, err := db.GetTip(txn)
	if err != nil {
		return src, err
	}
	if len(tip.Point.Hash) != 32 {
		return src, stakeproof.ErrInvalid
	}
	at := stakeproof.CompactPoint{
		Point: stakeproof.Point{
			Target: epoch.EpochId + 1,
			Slot:   tip.Point.Slot,
			Header: stakeproof.Hash(tip.Point.Hash),
		},
		Network: network, Start: epoch.StartSlot, Length: uint64(epoch.LengthInSlots),
	}
	engine := ls.engine()
	round, ok, err := engine.ResolveStakeRewardPrecomputeRoundInTxn(
		ctx,
		txn,
		at.Target,
		at.Slot,
		at.Start+at.Length,
		false,
	)
	if err != nil {
		return src, err
	}
	if !ok || round == nil {
		return src, errors.New(
			"frozen reward inputs unavailable for compact checkpoint",
		)
	}
	src.Basis, err = compactBasis(
		at,
		engine.RewardUpdateStabilityWindow(),
		round,
	)
	if err != nil {
		return src, err
	}
	pools, err := db.GetActivePoolKeyHashes(ctx, txn)
	if err != nil {
		return src, err
	}
	slices.SortFunc(pools, bytes.Compare)
	for _, k := range pools {
		if len(k) != 28 {
			return src, stakeproof.ErrInvalid
		}
		src.Basis.Pools = append(src.Basis.Pools, stakeproof.PoolID(k))
	}
	src.Accounts = func(yield func(stakeproof.Account) error) error {
		return ls.eachStakeAccount(ctx, txn, set, yield)
	}
	src.Outputs = func(yield func(stakeproof.Output) error) error {
		return eachStakeOutput(ctx, set, true, yield)
	}
	// Reconstruction is only necessary if retention pruned this snapshot.
	rebuilt := make(map[string][]*models.RewardStakeInput)
	for _, in := range round.ReconstructedStakeInputs {
		key := string(in.PoolKeyHash)
		rebuilt[key] = append(rebuilt[key], in)
	}
	src.Members = func(id stakeproof.PoolID, yield func(stakeproof.Credential, uint64, bool) error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows := rebuilt[string(id[:])]
		if len(rebuilt) == 0 {
			inputs, err := db.GetRewardStakeInputsInPoolKeyHashRange(
				round.Epochs.Snapshot,
				id[:],
				id[:],
				txn,
			)
			if err != nil {
				return err
			}
			rows = inputs
		}
		for _, r := range rows {
			if len(r.StakingKey) != 28 || r.Epoch != round.Epochs.Snapshot ||
				!bytes.Equal(r.PoolKeyHash, id[:]) ||
				r.CapturedSlot != round.RewardSnapshot.CapturedSlot ||
				r.BoundarySlot != round.RewardSnapshot.BoundarySlot {
				return errors.New("inconsistent frozen stake input")
			}
			key := stakeproof.Credential{
				Tag:  r.CredentialTag,
				Hash: stakeproof.PoolID(r.StakingKey),
			}
			if err := yield(key, uint64(r.Stake), r.Owner); err != nil {
				return err
			}
		}
		return nil
	}
	return src, nil
}

func compactBasis(
	at stakeproof.CompactPoint,
	window uint64,
	round *epochengine.StakeRewardPrecomputeRound,
) (stakeproof.CompactBasis, error) {
	s := round.RewardSnapshot
	p := round.Params
	if p.EpochLength != at.Length || p.FullPotRewardsEnabled ||
		p.PledgeLeverageEnabled ||
		p.MinPoolMargin != nil ||
		p.MinPoolCost != 0 {
		return stakeproof.CompactBasis{}, errors.New(
			"unsupported reward parameters",
		)
	}
	b := stakeproof.CompactBasis{
		At: at, Window: window, Snapshot: s.Epoch,
		MonetaryExpansion: p.MonetaryExpansion, TreasuryExpansion: p.TreasuryExpansion,
		Decentralization: p.Decentralization, PledgeInfluence: p.PledgeInfluence,
		ActiveSlotsCoeff: p.ActiveSlotsCoeff, OptimalPoolCount: p.OptimalPoolCount,
		MaxLovelaceSupply: p.MaxLovelaceSupply, ProtocolMajorVersion: p.ProtocolMajorVersion,
		Reserves: uint64(round.Pots.Reserves),
		Treasury: uint64(round.Pots.Treasury),
		Fees:     uint64(round.Pots.Fees),
		Active:   uint64(s.TotalActiveStake), Blocks: round.TotalBlocks,
	}
	if !s.Authoritative ||
		(s.ExcludedActiveStake != nil && *s.ExcludedActiveStake != 0) {
		return b, errors.New("incomplete frozen reward snapshot")
	}
	var members uint64
	for _, p := range round.PoolInputs {
		if len(p.PoolKeyHash) != 28 || len(p.RewardAccount) != 28 ||
			p.Margin == nil ||
			p.Margin.Rat == nil ||
			p.CapturedSlot != s.CapturedSlot ||
			p.BoundarySlot != s.BoundarySlot ||
			p.Epoch != s.Epoch {
			return b, errors.New("inconsistent frozen pool input")
		}
		members += p.DelegatorCount
		b.Frozen = append(b.Frozen, stakeproof.FrozenPool{
			ID: stakeproof.PoolID(p.PoolKeyHash),
			Account: stakeproof.Credential{
				Tag:  p.RewardAccountCredentialTag,
				Hash: stakeproof.PoolID(p.RewardAccount),
			},
			Margin: p.Margin.Rat, Pledge: uint64(p.Pledge), Cost: uint64(p.Cost),
			Stake: uint64(p.DelegatedStake), OwnerStake: uint64(p.OwnerStake),
			Produced: round.BlockCounts[string(p.PoolKeyHash)], Members: p.DelegatorCount,
		})
	}
	if members != s.TotalDelegators {
		return b, errors.New("incomplete frozen delegator count")
	}
	return b, nil
}
