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

package dingo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
)

// StakeProofHandler exposes retained mark snapshots and individual pool
// openings. Roots returned here still need independent authentication.
func (n *Node) StakeProofHandler() http.Handler {
	return stakeHandler(
		func(ctx context.Context, epoch uint64) (*stakeproof.Tree, error) {
			n.snapshotMu.RLock()
			defer n.snapshotMu.RUnlock()
			ls := n.wallClockLedger.Load()
			if ls == nil {
				return nil, errors.New(
					"ledger unavailable",
				)
			}
			return ls.MarkTree(ctx, epoch)
		},
	)
}

func stakeHandler(
	read func(context.Context, uint64) (*stakeproof.Tree, error),
) http.Handler {
	mux := http.NewServeMux()
	serve := func(w http.ResponseWriter, r *http.Request) {
		epoch, err := strconv.ParseUint(r.PathValue("epoch"), 10, 64)
		if err != nil {
			http.Error(w, "invalid epoch", http.StatusBadRequest)
			return
		}
		var pool stakeproof.PoolID
		id := r.PathValue("pool")
		if id != "" && pool.UnmarshalText([]byte(id)) != nil {
			http.Error(w, "invalid pool", http.StatusBadRequest)
			return
		}
		d, err := read(r.Context(), epoch)
		if errors.Is(err, ledger.ErrHistoricalStateUnavailable) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(
				w,
				"stake snapshot unavailable",
				http.StatusServiceUnavailable,
			)
			return
		}
		var response any
		if id != "" {
			p, err := d.Prove(pool)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			response = p
		} else {
			response = d.Distribution()
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		raw, err := json.Marshal(response)
		if err != nil {
			http.Error(
				w,
				"failed to encode snapshot",
				http.StatusInternalServerError,
			)
			return
		}
		_, _ = w.Write(raw)
	}
	mux.HandleFunc("GET /v1/marks/{epoch}", serve)
	mux.HandleFunc("GET /v1/marks/{epoch}/pools/{pool}", serve)
	return mux
}

// StakeProofBootstrap exports the stake checkpoint of the running mainnet
// node. It holds a read view for the duration of a full UTxO scan.
func (n *Node) StakeProofBootstrap(
	ctx context.Context,
) (*stakeproof.Bootstrap, error) {
	n.snapshotMu.RLock()
	defer n.snapshotMu.RUnlock()
	ls := n.wallClockLedger.Load()
	if ls == nil {
		return nil, errors.New("ledger unavailable")
	}
	return ls.StakeProofBootstrap(ctx)
}

// PrepareStakeProver indexes the pinned projection without first building
// a second copy of every account and output. The previous index is optional.
func (n *Node) PrepareStakeProver(
	ctx context.Context,
	previous *stakeproof.Prover,
) (*stakeproof.Prover, error) {
	n.snapshotMu.RLock()
	defer n.snapshotMu.RUnlock()
	ls := n.wallClockLedger.Load()
	if ls == nil {
		return nil, errors.New("ledger unavailable")
	}
	return ls.PrepareStakeProver(ctx, previous)
}

// WriteStakeProofBlocks writes the source file for stakeproof.Generate.
func (n *Node) WriteStakeProofBlocks(
	ctx context.Context, start, end stakeproof.Hash, w io.Writer,
) error {
	n.snapshotMu.RLock()
	defer n.snapshotMu.RUnlock()
	ls := n.wallClockLedger.Load()
	if ls == nil {
		return errors.New("ledger unavailable")
	}
	return ls.WriteStakeProofBlocks(ctx, start, end, w)
}

// WriteStakeLink streams a compressed link from retained canonical blocks.
// The start point must identify the block that the client has already
// applied. Publish the artifact only on success.
func (n *Node) WriteStakeLink(
	ctx context.Context,
	start stakeproof.Point,
	end stakeproof.Hash,
	w io.Writer,
) error {
	return n.streamStakeBlocks(
		ctx,
		start.Header,
		end,
		func(src io.Reader) error {
			return stakeproof.WriteLink(ctx, w, src, start, end, true)
		},
	)
}

// WriteCompactStakeLink packages retained blocks for the standalone
// verifier without reading a client's checkpoint or computing rewards.
func (n *Node) WriteCompactStakeLink(
	ctx context.Context,
	start stakeproof.CompactPoint,
	end stakeproof.Hash,
	w io.Writer,
) error {
	return n.streamStakeBlocks(
		ctx,
		start.Header,
		end,
		func(src io.Reader) error {
			return stakeproof.WriteCompactLink(ctx, w, src, start, end)
		},
	)
}

func (n *Node) streamStakeBlocks(
	ctx context.Context,
	start, end stakeproof.Hash,
	write func(io.Reader) error,
) error {
	src, sink := io.Pipe()
	// Closing the reader unblocks a pending database export if compression
	// or validation fails. Join it before returning to release the read view.
	done := make(chan error, 1)
	go func() {
		err := n.WriteStakeProofBlocks(ctx, start, end, sink)
		_ = sink.CloseWithError(err)
		done <- err
	}()
	err := write(src)
	_ = src.CloseWithError(err)
	return errors.Join(err, <-done)
}

// WriteCompactStakeCheckpoint exports a trusted starting view for a
// standalone Conway mark verification. Authenticate the returned digest
// separately from any subsequent distribution of the file.
func (n *Node) WriteCompactStakeCheckpoint(
	ctx context.Context,
	w io.Writer,
) (stakeproof.CompactPoint, stakeproof.Hash, error) {
	n.snapshotMu.RLock()
	defer n.snapshotMu.RUnlock()
	ls := n.wallClockLedger.Load()
	if ls == nil {
		return stakeproof.CompactPoint{}, stakeproof.Hash{}, errors.New(
			"ledger unavailable",
		)
	}
	return ls.WriteCompactStakeCheckpoint(ctx, w)
}

// WriteStakeContinuation exports the initial checkpoint for continuous
// Conway replay. The client must independently authenticate its digest.
func (n *Node) WriteStakeContinuation(
	ctx context.Context,
	w io.Writer,
) (stakeproof.CompactReceipt, error) {
	n.snapshotMu.RLock()
	defer n.snapshotMu.RUnlock()
	ls := n.wallClockLedger.Load()
	if ls == nil {
		return stakeproof.CompactReceipt{}, errors.New("ledger unavailable")
	}
	return ls.WriteStakeContinuation(ctx, w)
}
