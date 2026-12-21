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
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
)

func TestStakeLinksRejectUnverifiedSource(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	cfg := &config.Config{
		Network:      "mainnet",
		DatabasePath: t.TempDir() + "/unopened",
	}
	p := stakeproof.Point{
		Target: 556,
		Slot:   154396838,
		Header: stakeproof.Hash{9},
	}
	marks, err := FollowStakeLinks(
		t.Context(),
		cfg,
		logger,
		p,
		stakeproof.Hash{2},
		bytes.NewReader([]byte("bad proof")),
	)
	require.Error(t, err)
	require.Nil(t, marks)
	require.NoDirExists(t, cfg.DatabasePath)
	cfg.Network = "preview"
	_, err = FollowStakeLinks(t.Context(), cfg, logger, p, stakeproof.Hash{2})
	require.ErrorContains(t, err, "mainnet")
}

// Exercise the replay adapter across two real boundaries with the bundled
// Preview chain. The public entry point only accepts mainnet Conway links.
func TestStakeLinkLedgerContinuation(t *testing.T) {
	t.Parallel()
	db := newFileTestDB(t)
	cfg := &config.Config{Network: "preview"}
	logger := slog.New(slog.DiscardHandler)
	ctx := t.Context()
	require.NoError(
		t,
		LoadWithDB(ctx, cfg, logger, copyImmutableChunkPrefix(t, 19), db),
	)
	tip, err := db.GetTip(nil)
	require.NoError(t, err)
	require.Less(t, tip.Point.Slot, uint64(previewEpochLength))
	imm, err := immutable.New(copyImmutableChunkPrefix(t, 42))
	require.NoError(t, err)
	blocks := readImmutableFixtureBlocks(t, imm)
	var i int
	for i < len(blocks) && blocks[i].Slot <= tip.Point.Slot {
		i++
	}
	job := &stakeReplay{
		network:   2,
		era:       gledger.EraIdAlonzo,
		blockType: gledger.BlockTypeAlonzo,
		start: stakeproof.Point{
			Target: 1,
			Slot:   tip.Point.Slot,
			Header: stakeproof.Hash(tip.Point.Hash),
		},
		next: func() ([]byte, error) {
			if i >= len(blocks) {
				return nil, io.EOF
			}
			b := blocks[i]
			i++
			return b.Cbor, nil
		},
	}
	load := func() error { return LoadWithDB(ctx, cfg, logger, "", db, func(o *loadOptions) { o.stake = job }) }
	job.start.Header[0] ^= 1
	require.ErrorContains(t, load(), "proof start")
	job.start.Header[0] ^= 1
	for epoch := uint64(1); epoch <= 2; epoch++ {
		j := i
		for j < len(blocks) && blocks[j].Slot < epoch*previewEpochLength {
			j++
		}
		require.Less(t, j, len(blocks))
		job.end = stakeproof.Point{
			Target: epoch + 1,
			Slot:   blocks[j].Slot,
			Header: stakeproof.Hash(blocks[j].Hash),
		}
		require.NoError(t, load())
		require.Equal(t, j+1, i)
		d := job.marks[epoch-1]
		require.Equal(t, epoch, d.Epoch)
		require.Equal(t, uint32(2), d.Network)
		require.NoError(t, d.Verify(d.Root))
		job.start = job.end
	}
	requireLoadedReplayPrefix(t, db, blocks[:i])
}
