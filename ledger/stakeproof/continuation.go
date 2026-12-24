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

package stakeproof

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"golang.org/x/crypto/blake2b"
)

const continuationDomain = "dingo/stake/conway/continuation/1"

// Anchor identifies a retained block without its body.
type Anchor struct {
	Slot, Number   uint64
	Header, Parent Hash
}

// Continuation identifies the applied tip, the first block of this epoch,
// the last block of the previous epoch and the last block before the
// nonce freeze. Absent blocks have a zero anchor.
type Continuation struct {
	At              CompactPoint
	Genesis         Hash
	Tip, Frozen     Anchor
	Previous, First Anchor
}

func (s Continuation) validate() error {
	if _, err := s.At.profile(); err != nil {
		return err
	}
	if s.At.Header != s.Tip.Header || s.At.Slot != s.Tip.Slot ||
		s.Genesis == (Hash{}) {
		return ErrInvalid
	}
	if s.First.Header == (Hash{}) || s.First.Slot < s.At.Start ||
		s.First.Slot > s.Tip.Slot ||
		(s.First.Slot == s.Tip.Slot && s.First != s.Tip) {
		return ErrInvalid
	}
	if p := s.Previous; p != (Anchor{}) &&
		(p.Header == (Hash{}) || p.Slot >= s.At.Start) {
		return ErrInvalid
	}
	if f := s.Frozen; f != (Anchor{}) &&
		(f.Slot >= s.At.Slot || f.Slot < s.First.Slot || f.Header == (Hash{}) ||
			(f.Slot == s.First.Slot && f != s.First)) {
		return ErrInvalid
	}
	return nil
}

// WriteContinuation binds the applied state and its point in a single
// compressed file. Discard partial output on any error.
func WriteContinuation(
	w io.Writer,
	s Continuation,
	rows func(io.Writer) error,
) (CompactReceipt, error) {
	var empty CompactReceipt
	if err := s.validate(); err != nil {
		return empty, err
	}
	h, err := blake2b.New256(nil)
	if err != nil {
		return empty, err
	}
	z, err := (Encoding{Zstd: true}).writer(io.MultiWriter(w, h))
	if err != nil {
		return empty, err
	}
	if _, err = io.WriteString(z, continuationDomain); err == nil {
		err = binary.Write(z, order, s)
	}
	if err == nil {
		err = rows(z)
	}
	if err = errors.Join(err, z.Close()); err != nil {
		return empty, err
	}
	return CompactReceipt{CompactPoint: s.At, Digest: Hash(h.Sum(nil))}, nil
}

// ReadContinuation authenticates a private copy before any storage decoder
// sees the input. A second read from a peer-controlled file could race a
// replacement after the digest check.
func ReadContinuation(
	ctx context.Context,
	src io.Reader,
	trusted Hash,
	load func(Continuation, io.Reader) error,
) error {
	if trusted == (Hash{}) {
		return ErrInvalid
	}
	f, err := os.CreateTemp("", "dingo-continuation-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	h, err := blake2b.New256(nil)
	if err != nil {
		return err
	}
	if _, err = io.Copy(io.MultiWriter(f, h), contextReader{ctx, src}); err != nil {
		return err
	}
	if Hash(h.Sum(nil)) != trusted {
		return fmt.Errorf("%w: checkpoint digest", ErrInvalid)
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r, closeStream, err := openStream(contextReader{ctx, f})
	if err != nil {
		return err
	}
	defer closeStream()
	var domain [len(continuationDomain)]byte
	if _, err = io.ReadFull(r, domain[:]); err != nil {
		return err
	}
	if string(domain[:]) != continuationDomain {
		return fmt.Errorf(
			"%w: continuous verification requires a continuation checkpoint",
			ErrInvalid,
		)
	}
	var s Continuation
	if err = binary.Read(r, order, &s); err != nil {
		return err
	}
	if err = s.validate(); err != nil {
		return err
	}
	if err = load(s, r); err != nil {
		return err
	}
	return endOfFile(r)
}

// ReplayCompact authenticates all intervals up to one independently
// authenticated canonical header before exposing any transaction to replay.
// Projected blocks have empty witness sets and metadata. They must stay in
// the verifier's private scratch ledger and never enter a node or a chain.
func ReplayCompact(
	ctx context.Context,
	start CompactPoint,
	end Hash,
	links []io.Reader,
	apply func(ledger.Block, *CompactPoint) error,
) error {
	if len(links) == 0 || end == (Hash{}) {
		return ErrInvalid
	}
	f, err := os.CreateTemp("", "dingo-compact-links-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	w := bufio.NewWriter(f)
	store := func(_ uint64, _ bool, _ *blockProof, raw []byte) error { return WriteBlock(w, raw) }
	points := make([]CompactPoint, 0, len(links))
	for i, src := range links {
		start, err = walkCompactLink(ctx, src, start, store)
		if err != nil {
			return fmt.Errorf("link %d: %w", i, err)
		}
		points = append(points, start)
	}
	if start.Header != end {
		return fmt.Errorf("%w: wrong compact endpoint", ErrInvalid)
	}
	if err = w.Flush(); err != nil {
		return err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r := bufio.NewReader(contextReader{ctx, f})
	for _, p := range points {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			raw, err := readFrame(r)
			if err != nil {
				return err
			}
			b, err := safedecode.Guard(
				func() (ledger.Block, error) { return projectedBlock(raw) },
			)
			if err != nil {
				return err
			}
			if b.SlotNumber() == p.Slot {
				if b.Hash() != p.Header {
					return ErrInvalid
				}
				if err = apply(b, &p); err != nil {
					return err
				}
				break
			}
			if err = apply(b, nil); err != nil {
				return err
			}
		}
	}
	return endOfFile(r)
}

func projectedBlock(raw []byte) (ledger.Block, error) {
	var b blockProof
	if err := b.decode(raw, ledger.BlockTypeConway, true); err != nil {
		return nil, err
	}
	var txs []cbor.RawMessage
	if _, err := cbor.DecodeUntrustedExact(b.Bodies, &txs); err != nil {
		return nil, err
	}
	// The authenticated body hash covers the original encoded transaction
	// array. Preserve those bytes (and hence transaction IDs) verbatim.
	witnesses := make([]cbor.RawMessage, len(txs))
	for i := range witnesses {
		witnesses[i] = cbor.RawMessage{0xa0}
	}
	encoded, err := cbor.Encode(
		[]any{
			cbor.RawMessage(b.Header),
			cbor.RawMessage(b.Bodies),
			witnesses,
			map[uint]any{},
			cbor.RawMessage(b.Invalid),
		},
	)
	if err != nil {
		return nil, err
	}
	return conway.NewConwayBlockFromCbor(
		encoded,
		common.VerifyConfig{SkipBodyHashValidation: true},
	)
}
