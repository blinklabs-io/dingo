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

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// FollowStakeLinks advances a private offline copy of an authenticated
// mainnet ledger. Authentication of the entire batch precedes opening the
// database. As with immutable load, a local replay error can commit a
// prefix. Keep the original checkpoint until replay finishes successfully.
func FollowStakeLinks(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
	start stakeproof.Point,
	end stakeproof.Hash,
	links ...io.Reader,
) ([]stakeproof.Distribution, error) {
	if cfg.Network != "mainnet" || cfg.DatabasePath == "" ||
		(cfg.NetworkMagic != 0 && cfg.NetworkMagic != 764824073) ||
		cfg.StartEra != config.StartEraDefault || cfg.FullPotRewardsEnabled || cfg.PledgeLeverageEnabled || cfg.DelegatorInactivityEnabled || cfg.MinPoolMargin != 0 {
		return nil, errors.New(
			"stake replay needs an offline mainnet database and standard rules",
		)
	}
	evidence, err := stakeproof.AuthenticateConway(ctx, start, end, links...)
	if err != nil {
		return nil, err
	}
	defer evidence.Close()
	if err := MigrateToIndexerDB(ctx, cfg, logger); err != nil {
		return nil, err
	}
	job := &stakeReplay{
		start:     evidence.Start(),
		next:      evidence.Next,
		network:   764824073,
		era:       gledger.EraIdConway,
		blockType: gledger.BlockTypeConway,
	}
	// One load per boundary lets us read its snapshot before pruning, even
	// on a verifier that does not retain historical marks.
	for _, point := range evidence.Boundaries() {
		job.end = point
		err = LoadWithDB(
			ctx,
			cfg,
			logger,
			"",
			nil,
			func(o *loadOptions) { o.stake = job },
		)
		if err != nil {
			return nil, fmt.Errorf("replay mark %d: %w", point.Target-1, err)
		}
		job.start = point
	}
	return job.marks, nil
}

type stakeReplay struct {
	next           func() ([]byte, error)
	network        uint32
	era, blockType uint
	start, end     stakeproof.Point
	marks          []stakeproof.Distribution
}

func matchesLedger(point ocommon.Point, p stakeproof.Point) bool {
	return point.Slot == p.Slot && bytes.Equal(point.Hash, p.Header[:])
}

func (j *stakeReplay) checkStart(ls *ledger.LedgerState, c *chain.Chain) error {
	if ls.CurrentEraID() != j.era || ls.CurrentEpoch() != j.start.Target-1 ||
		!matchesLedger(
			ls.Tip().Point,
			j.start,
		) || !matchesLedger(c.Tip().Point, j.start) {
		return errors.New(
			"expected an authenticated local Conway ledger and chain at the proof start",
		)
	}
	return nil
}

func (j *stakeReplay) copyBlocks(
	ctx context.Context,
	c *chain.Chain,
	batches chan<- []gledger.Block,
) (int, uint64, error) {
	n := 0
	for {
		batch := make([]gledger.Block, 0, loadBlockBatchSize)
		var last bool
		for len(batch) < cap(batch) && !last {
			raw, err := j.next()
			if err != nil {
				return n, 0, err
			}
			b, err := models.DecodeBlockCbor(
				j.blockType,
				raw,
				lcommon.VerifyConfig{},
			)
			if err != nil {
				return n, 0, err
			}
			last = b.Hash() == j.end.Header
			batch = append(batch, b)
		}
		if err := c.AddBlocks(ctx, batch); err != nil {
			return n, 0, err
		}
		select {
		case batches <- batch:
			n += len(batch)
		case <-ctx.Done():
			return n, 0, ctx.Err()
		}
		if last {
			return n, j.end.Slot, nil
		}
	}
}

func (j *stakeReplay) capture(
	ctx context.Context,
	ls *ledger.LedgerState,
) error {
	if !matchesLedger(ls.Tip().Point, j.end) ||
		ls.CurrentEpoch() != j.start.Target ||
		ls.CurrentEraID() != j.era {
		return errors.New("replay did not reach the expected Conway boundary")
	}
	d, err := ls.MarkDistribution(ctx, j.start.Target)
	if err != nil {
		return err
	}
	j.marks = append(j.marks, d)
	return nil
}

// ExportStakeCheckpoint opens an offline ledger through the normal load
// path and exports the applied tip without feeding new blocks.
func ExportStakeCheckpoint(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
	w io.Writer,
) (stakeproof.CompactReceipt, error) {
	return exportStake(ctx, cfg, logger, w, false)
}

// ExportStakeContinuation exports the applied state for consecutive
// compact Conway transitions without consuming any new blocks.
func ExportStakeContinuation(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
	w io.Writer,
) (stakeproof.CompactReceipt, error) {
	return exportStake(ctx, cfg, logger, w, true)
}

func exportStake(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
	w io.Writer,
	continuous bool,
) (stakeproof.CompactReceipt, error) {
	var receipt stakeproof.CompactReceipt
	if cfg.DatabasePath == "" {
		return receipt, errors.New(
			"compact export requires an offline database",
		)
	}
	err := LoadWithDB(ctx, cfg, logger, "", nil, func(opts *loadOptions) {
		opts.exportStake = func(ls *ledger.LedgerState) error {
			var err error
			if continuous {
				receipt, err = ls.WriteStakeContinuation(ctx, w)
				return err
			}
			receipt.CompactPoint, receipt.Digest, err = ls.WriteCompactStakeCheckpoint(
				ctx,
				w,
			)
			return err
		}
	})
	return receipt, err
}
