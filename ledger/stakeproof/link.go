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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"golang.org/x/crypto/blake2b"
)

// A link includes the entire crossing block. The mark precedes the body.
// The next replay starts after it. The provider never supplies a
// replacement state or an independently trusted intermediate root.
const linkDomain = "dingo/mainnet/stake/link/v1"

func (p Point) linkProfile() (uint, Mark, error) {
	if p.Target >= 508 {
		return p.profile()
	}
	// The initial Shelley rounds have no pool reward credits. Later
	// performance rounds need the frozen reward inputs of the full ledger.
	if p.Target < 209 || p.Target > 211 || p.Header == (Hash{}) {
		return 0, Mark{}, errors.New("unsupported link profile")
	}
	boundary := uint64(firstSlot) + (p.Target-208)*epochLength
	if (p.Target == 209 && p.Slot != firstSlot-1) ||
		(p.Target != 209 && (p.Slot < boundary-epochLength || p.Slot >= boundary)) {
		return 0, Mark{}, ErrInvalid
	}
	return ledger.BlockTypeShelley, Mark{
		Network:  mainnet,
		Epoch:    p.Target,
		Boundary: boundary,
	}, nil
}

// WriteLink packages the exclusive-start, inclusive-end output of
// Node.WriteStakeProofBlocks. The producer needs no client ledger state.
// Discard the output on error.
func WriteLink(
	ctx context.Context,
	w io.Writer,
	blocks io.Reader,
	start Point,
	end Hash,
	compress bool,
) (err error) {
	if _, _, err := start.linkProfile(); err != nil {
		return err
	}
	out, err := (Encoding{Zstd: compress}).writer(w)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	if _, err = io.WriteString(out, linkDomain); err != nil {
		return err
	}
	if err = binary.Write(out, order, start); err != nil {
		return err
	}
	next, err := walkLink(ctx, blocks, start, out, nil)
	if err != nil {
		return err
	}
	if next.Header != end {
		return fmt.Errorf("%w: wrong link endpoint", ErrInvalid)
	}
	return nil
}

type visitBlock func(slot uint64, crossing bool, b *blockProof, raw []byte) error

func readLink(
	ctx context.Context,
	stream io.Reader,
	start Point,
	visit visitBlock,
) (Point, error) {
	r, closeStream, err := openStream(stream)
	if err != nil {
		return Point{}, err
	}
	defer closeStream()
	var prefix [len(linkDomain)]byte
	if _, err = io.ReadFull(r, prefix[:]); err != nil {
		return Point{}, err
	}
	var p Point
	if string(prefix[:]) != linkDomain {
		return Point{}, ErrInvalid
	}
	if err := binary.Read(r, order, &p); err != nil {
		return Point{}, err
	}
	if p != start {
		return Point{}, fmt.Errorf(
			"%w: link does not extend checkpoint",
			ErrInvalid,
		)
	}
	return walkLink(ctx, r, start, nil, visit)
}

func walkLink(
	ctx context.Context,
	r io.Reader,
	start Point,
	out io.Writer,
	visit visitBlock,
) (Point, error) {
	typ, m, err := start.linkProfile()
	if err != nil {
		return Point{}, err
	}
	return walkInterval(ctx, r, start, out, visit, intervalProfile{
		typ: typ, boundary: m.Boundary, length: epochLength, compact: typ == ledger.BlockTypeShelley,
	})
}

type intervalProfile struct {
	typ              uint
	boundary, length uint64
	compact          bool
}

func walkInterval(
	ctx context.Context,
	r io.Reader,
	start Point,
	out io.Writer,
	visit visitBlock,
	profile intervalProfile,
) (Point, error) {
	typ, compact := profile.typ, profile.compact
	prev, slot := start.Header, start.Slot
	for {
		if err := ctx.Err(); err != nil {
			return Point{}, err
		}
		raw, err := readFrame(r)
		if err != nil {
			return Point{}, fmt.Errorf("link after slot %d: %w", slot, err)
		}
		var b blockProof
		if err = b.decode(raw, typ, compact && out == nil); err != nil {
			return Point{}, err
		}
		h, err := b.extends(typ, prev, slot)
		if err != nil {
			return Point{}, err
		}
		if h.SlotNumber() >= profile.boundary+profile.length ||
			(len(b.Invalid) == 0) != (typ == ledger.BlockTypeShelley) || b.bodyHash() != h.BlockBodyHash() {
			return Point{}, fmt.Errorf(
				"%w: invalid link after slot %d",
				ErrInvalid,
				slot,
			)
		}
		prev, slot = blake2b.Sum256(b.Header), h.SlotNumber()
		crossing := slot >= profile.boundary
		if out != nil {
			if compact {
				raw, err = cbor.Encode(b)
				if err != nil {
					return Point{}, err
				}
			}
			if err := WriteBlock(out, raw); err != nil {
				return Point{}, err
			}
		} else if err := visit(slot, crossing, &b, raw); err != nil {
			return Point{}, err
		}
		if crossing {
			var trailing [1]byte
			if _, err := io.ReadFull(r, trailing[:]); err != io.EOF {
				if err != nil {
					return Point{}, err
				}
				return Point{}, fmt.Errorf("%w: trailing link data", ErrInvalid)
			}
			return Point{
				Target: start.Target + 1,
				Slot:   slot,
				Header: prev,
			}, nil
		}
	}
}

// ConwayRange holds authenticated mainnet blocks in a private temporary
// file. Close it to release the file. A verifier must replay the blocks on
// its own authenticated ledger to derive the marks.
type ConwayRange struct {
	file  *os.File
	start Point
	next  []Point
}

// AuthenticateConway checks every link before any block can enter the
// ledger. The caller authenticates start and the last canonical header.
// No intermediate boundary hash has to come from a trusted source.
func AuthenticateConway(
	ctx context.Context,
	start Point,
	end Hash,
	links ...io.Reader,
) (*ConwayRange, error) {
	if start.Target < 508 || len(links) == 0 || end == (Hash{}) {
		return nil, ErrInvalid
	}
	f, err := os.CreateTemp("", "dingo-stake-*")
	if err != nil {
		return nil, err
	}
	result := &ConwayRange{file: f, start: start}
	complete := false
	defer func() {
		if !complete {
			_ = result.Close()
		}
	}()
	save := func(_ uint64, _ bool, _ *blockProof, raw []byte) error { return WriteBlock(f, raw) }
	p := start
	for i, r := range links {
		p, err = readLink(ctx, r, p, save)
		if err != nil {
			return nil, fmt.Errorf("link %d: %w", i, err)
		}
		result.next = append(result.next, p)
	}
	if p.Header != end {
		return nil, fmt.Errorf("%w: wrong chain endpoint", ErrInvalid)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	complete = true
	return result, nil
}

// Start returns the required local ledger point before replay.
func (r *ConwayRange) Start() Point { return r.start }

// Boundaries returns the point immediately after each crossing block.
func (r *ConwayRange) Boundaries() []Point { return append([]Point(nil), r.next...) }

// Next reads the next authenticated full block, returning io.EOF at the end.
func (r *ConwayRange) Next() ([]byte, error) { return readFrame(r.file) }

// Close discards all staged evidence.
func (r *ConwayRange) Close() error {
	return errors.Join(r.file.Close(), os.Remove(r.file.Name()))
}
