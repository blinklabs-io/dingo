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

// Package continuous replays authenticated compact Conway links using
// Dingo's ledger and epoch engine in a disposable local store.
package continuous

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob/badger"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/blinklabs-io/gouroboros/protocol/common"
)

// Result binds the marks captured before each crossing block to the
// verifier's own checkpoint after the final crossing block.
type Result struct {
	Distributions []stakeproof.Distribution `json:"distributions"`
	Next          stakeproof.CompactReceipt `json:"next"`
}

// Verify authenticates a checkpoint and a sequence of compact links. Supply
// the digest from a trusted bootstrap or the previous Result.Next. The end
// hash must identify a separately authenticated valid canonical header.
// On success next contains a checkpoint for the next call. On failure
// discard any partial output and keep the original checkpoint.
func Verify(
	ctx context.Context,
	cfg *cardano.CardanoNodeConfig,
	checkpoint io.Reader,
	trusted, end stakeproof.Hash,
	next io.Writer,
	links ...io.Reader,
) (Result, error) {
	var empty Result
	if len(links) == 0 || end == (stakeproof.Hash{}) || next == nil {
		return empty, stakeproof.ErrInvalid
	}
	genesis, err := ledger.StakeGenesis(cfg)
	if err != nil {
		return empty, err
	}
	dir, err := os.MkdirTemp("", "dingo-stake-client-*")
	if err != nil {
		return empty, err
	}
	defer os.RemoveAll(dir)
	var start stakeproof.Continuation
	var set *utxoset.Set
	err = stakeproof.ReadContinuation(
		ctx,
		checkpoint,
		trusted,
		func(s stakeproof.Continuation, r io.Reader) error {
			g := cfg.ShelleyGenesis()
			if s.Genesis != genesis || s.At.Network != g.NetworkMagic ||
				g.EpochLength <= 0 || s.At.Length != uint64(g.EpochLength) {
				return fmt.Errorf(
					"%w: wrong genesis or network",
					stakeproof.ErrInvalid,
				)
			}
			start = s
			var e error
			set, e = utxoset.OpenStakeProjection(
				ctx,
				filepath.Join(dir, "state"),
				r,
			)
			return e
		},
	)
	if set != nil {
		defer set.Close()
	}
	if err != nil {
		return empty, fmt.Errorf("load continuation: %w", err)
	}
	if set == nil {
		return empty, stakeproof.ErrInvalid
	}
	tip, ok, err := set.Tip()
	if err != nil {
		return empty, err
	}
	if !ok || tip.Slot != start.At.Slot ||
		!bytes.Equal(tip.Hash, start.At.Header[:]) {
		return empty, fmt.Errorf("%w: state tip", stakeproof.ErrInvalid)
	}
	db, err := scratchDB(ctx, dir, start, cfg)
	if err != nil {
		return empty, err
	}
	defer db.Close()
	cm, err := chain.NewManager(ctx, db, nil)
	if err != nil {
		return empty, err
	}
	logger := slog.New(slog.DiscardHandler)
	ls, err := ledger.NewStakeReplay(ctx, ledger.LedgerStateConfig{
		Database:              db,
		ChainManager:          cm,
		CardanoNodeConfig:     cfg,
		UtxoSet:               set,
		Logger:                logger,
		ManualBlockProcessing: true,
		TrustedReplay:         true,
	})
	if err != nil {
		return empty, err
	}
	defer ls.Close() //nolint:contextcheck // Shutdown must finish even on cancellation.
	if err = checkTip(ls, start.At); err != nil {
		return empty, err
	}
	var result Result
	resume := ls.PauseChainIngest()
	defer resume()
	batch := make([]gledger.Block, 0, min(64, ledger.MaxTrustedBatchBlocks))
	var last stakeproof.CompactPoint
	apply := func(b gledger.Block, boundary *stakeproof.CompactPoint) error {
		batch = append(batch, b)
		if len(batch) < cap(batch) && boundary == nil {
			return nil
		}
		if _, err := ls.ApplyTrustedBatch(ctx, ls.Tip().Point, batch); err != nil {
			return fmt.Errorf("apply through slot %d: %w", b.SlotNumber(), err)
		}
		clear(batch)
		batch = batch[:0]
		if boundary == nil {
			return nil
		}
		if err := checkTip(ls, *boundary); err != nil {
			return err
		}
		mark, err := ls.MarkDistribution(ctx, boundary.Target-1)
		if err != nil {
			return err
		}
		if mark.Network != boundary.Network || mark.Boundary != boundary.Start {
			return stakeproof.ErrInvalid
		}
		result.Distributions = append(result.Distributions, mark)
		last = *boundary
		return nil
	}
	if err = stakeproof.ReplayCompact(ctx, start.At, end, links, apply); err != nil {
		return empty, err
	}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	result.Next, err = ls.WriteStakeContinuation(ctx, next)
	if err != nil {
		return empty, err
	}
	if result.Next.CompactPoint != last ||
		len(result.Distributions) != len(links) {
		return empty, stakeproof.ErrInvalid
	}
	return result, nil
}

func checkTip(ls *ledger.LedgerState, p stakeproof.CompactPoint) error {
	tip := ls.Tip().Point
	if tip.Slot != p.Slot || !bytes.Equal(tip.Hash, p.Header[:]) ||
		ls.CurrentEpoch() != p.Target-1 ||
		ls.CurrentEraID() != gledger.EraIdConway {
		return fmt.Errorf(
			"%w: replay did not reach Conway slot %d",
			stakeproof.ErrInvalid,
			p.Slot,
		)
	}
	return nil
}

func scratchDB(
	ctx context.Context,
	dir string,
	s stakeproof.Continuation,
	cfg *cardano.CardanoNodeConfig,
) (*database.Database, error) {
	blob, err := badger.New(
		badger.WithDataDir(dir),
		badger.WithGc(false),
		badger.WithBlockCacheSize(16<<20),
		badger.WithValueLogFileSize(32<<20),
		badger.WithMemTableSize(32<<20),
	)
	if err != nil {
		return nil, err
	}
	db, err := database.New(
		ctx,
		&database.Config{
			DataDir: dir,
			AlonzoLovelacePerUtxoWord: cardano.AlonzoLovelacePerUtxoWord(
				cfg,
				"",
				"",
			),
		},
		database.Stores{Blob: blob},
	)
	if err != nil {
		return nil, errors.Join(
			err,
			blob.CloseContext(context.WithoutCancel(ctx)),
		)
	}
	// A single block may be both the first in the epoch and the tip.
	// Insert distinct metadata rows in chain order for RUPD and nonces.
	var previous stakeproof.Anchor
	for _, b := range []stakeproof.Anchor{s.Previous, s.First, s.Frozen, s.Tip} {
		if b == (stakeproof.Anchor{}) || b == previous {
			continue
		}
		previous = b
		anchor := models.Block{
			Slot:     b.Slot,
			Hash:     b.Header[:],
			PrevHash: b.Parent[:],
			Number:   b.Number,
			Type:     gledger.BlockTypeConway,
		}
		if err = db.BlockCreate(anchor, nil); err != nil {
			return nil, errors.Join(err, db.Close())
		}
	}
	tip := chainsync.Tip{
		Point:       common.NewPoint(s.At.Slot, s.At.Header[:]),
		BlockNumber: s.Tip.Number,
	}
	if err = db.SetTip(tip, nil); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}
