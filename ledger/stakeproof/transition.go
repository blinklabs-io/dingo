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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"golang.org/x/crypto/blake2b"
)

// A source frame contains a raw node-to-node block without its era wrapper.
// A proof frame replaces witnesses and metadata with their two hashes. The
// final frame contains only the first header at or beyond the boundary.
func readFrame(r io.Reader) ([]byte, error) {
	var size uint32
	if err := binary.Read(r, order, &size); err != nil {
		return nil, err
	}
	// Both supported mainnet eras fit in the 2 MiB Ouroboros block limit.
	if size == 0 || size > 2<<20 {
		return nil, errors.New("invalid block length")
	}
	b := make([]byte, size)
	_, err := io.ReadFull(r, b)
	return b, err
}

// WriteBlock appends one raw CBOR block to a transition source file.
func WriteBlock(w io.Writer, raw []byte) error {
	if len(raw) == 0 || len(raw) > 2<<20 {
		return errors.New("invalid block length")
	}
	//nolint:gosec // size checked against the block limit above
	if err := binary.Write(w, order, uint32(len(raw))); err != nil {
		return err
	}
	_, err := w.Write(raw)
	return err
}

type blockProof struct {
	cbor.StructAsArray
	Header    []byte
	Bodies    []byte
	Witness   Hash
	Auxiliary Hash
	Invalid   []byte
}

func (b *blockProof) decode(raw []byte, typ uint, compact bool) error {
	if compact {
		_, err := cbor.DecodeUntrustedExact(raw, b)
		return err
	}
	var fields []cbor.RawMessage
	if _, err := cbor.DecodeUntrustedExact(raw, &fields); err != nil {
		return err
	}
	want := 4
	if typ == ledger.BlockTypeConway {
		want++
	}
	if len(fields) != want {
		return errors.New("wrong block shape")
	}
	b.Header = fields[0]
	b.Bodies = fields[1]
	b.Witness = blake2b.Sum256(fields[2])
	b.Auxiliary = blake2b.Sum256(fields[3])
	if want == 5 {
		b.Invalid = fields[4]
	}
	return nil
}

func (b *blockProof) extends(
	typ uint,
	prev Hash,
	slot uint64,
) (ledger.BlockHeader, error) {
	h, err := safedecode.Guard(func() (ledger.BlockHeader, error) {
		return ledger.NewBlockHeaderFromCbor(typ, b.Header)
	})
	if err != nil {
		return nil, err
	}
	if h.PrevHash() != prev || h.SlotNumber() <= slot {
		return nil, fmt.Errorf(
			"%w: disconnected header after %d",
			ErrInvalid,
			slot,
		)
	}
	if ch, ok := h.(*ledger.ConwayBlockHeader); ok {
		major := ch.Body.ProtoVersion.Major
		if major < 9 || major > 11 {
			return nil, errors.New("unsupported protocol version")
		}
	}
	return h, nil
}

func (b *blockProof) bodyHash() Hash {
	tx := blake2b.Sum256(b.Bodies)
	var buf [128]byte
	copy(buf[:], tx[:])
	copy(buf[32:], b.Witness[:])
	copy(buf[64:], b.Auxiliary[:])
	if len(b.Invalid) == 0 {
		return blake2b.Sum256(buf[:96])
	}
	invalid := blake2b.Sum256(b.Invalid)
	copy(buf[96:], invalid[:])
	return blake2b.Sum256(buf[:])
}

func endOfFile(r *bufio.Reader) error {
	_, err := r.ReadByte()
	if err == io.EOF {
		return nil
	}
	if err == nil {
		return errors.New("trailing proof data")
	}
	return err
}

type blockStream struct {
	compact    bool
	out        io.Writer
	headersIn  *bufio.Reader
	headersOut io.Writer
	apply      *replay
}

func walk(
	r *bufio.Reader,
	point Point,
	end Hash,
	compact bool,
	out io.Writer,
	apply *replay,
) error {
	return (blockStream{compact: compact, out: out, apply: apply}).walk(
		r,
		point,
		end,
	)
}

// walk authenticates the entire interval, including empty blocks and the
// boundary crossing. A chain of otherwise valid blocks is not canonical
// unless it terminates at the independently supplied header hash.
func (s blockStream) walk(
	r *bufio.Reader,
	point Point,
	end Hash,
) error {
	compact, out, apply := s.compact, s.out, s.apply
	typ, mark, err := point.profile()
	if err != nil {
		return err
	}
	prev, slot := point.Header, point.Slot
	for {
		frame, err := readFrame(r)
		if err != nil {
			return fmt.Errorf("block after slot %d: %w", slot, err)
		}
		var b blockProof
		if err := b.decode(frame, typ, compact); err != nil {
			return err
		}
		if s.headersIn != nil {
			if len(b.Header) != 0 {
				return ErrInvalid
			}
			b.Header, err = readFrame(s.headersIn)
			if err != nil {
				return fmt.Errorf("detached header: %w", err)
			}
		}
		h, err := b.extends(typ, prev, slot)
		if err != nil {
			return err
		}
		prev = blake2b.Sum256(b.Header)
		slot = h.SlotNumber()
		last := slot >= mark.Boundary
		if last {
			if prev != end || slot >= mark.Boundary+epochLength {
				return fmt.Errorf("%w: wrong boundary header", ErrInvalid)
			}
			if compact &&
				(len(b.Bodies) != 0 || len(b.Invalid) != 0 || b.Witness != (Hash{}) || b.Auxiliary != (Hash{})) {
				return ErrInvalid
			}
		}
		if !last || !compact {
			if (typ == ledger.BlockTypeConway) != (len(b.Invalid) > 0) ||
				b.bodyHash() != h.BlockBodyHash() {
				return fmt.Errorf("%w: body hash at %d", ErrInvalid, slot)
			}
		}
		if !last && apply != nil {
			if err := apply.block(slot, b.Bodies, b.Invalid); err != nil {
				return fmt.Errorf("slot %d: %w", slot, err)
			}
		}
		if out != nil {
			if last {
				b = blockProof{Header: b.Header}
			}
			if s.headersOut != nil {
				if err := WriteBlock(s.headersOut, b.Header); err != nil {
					return err
				}
				b.Header = nil
			}
			raw, err := cbor.Encode(b)
			if err != nil {
				return err
			}
			if err := WriteBlock(out, raw); err != nil {
				return err
			}
		}
		if last {
			return nil
		}
	}
}

// Generate writes a transition from an authenticated stake projection to
// the next mark. The source must remain unchanged through both passes.
// Discard partial output on error.
func Generate(
	blocks io.ReadSeeker,
	b *Bootstrap,
	end Hash,
	w io.Writer,
) (Distribution, error) {
	p, err := b.Prepare()
	if err != nil {
		return Distribution{}, err
	}
	return p.Generate(blocks, end, w)
}

// Generate writes a v1 proof using the precomputed state index.
func (p *Prover) Generate(
	blocks io.ReadSeeker,
	end Hash,
	w io.Writer,
) (Distribution, error) {
	return p.generate(blocks, end, w, nil)
}

func (p *Prover) generate(
	blocks io.ReadSeeker,
	end Hash,
	w, headers io.Writer,
) (Distribution, error) {
	cp := *p.cp
	root := *cp.state
	cp.state = &root
	_, m, err := cp.point.profile()
	if err != nil {
		return Distribution{}, err
	}
	state := newReplay(&cp, m)
	src := bufio.NewReader(blocks)
	if err := walk(src, cp.point, end, false, nil, state); err != nil {
		return Distribution{}, err
	}
	if err := endOfFile(src); err != nil {
		return Distribution{}, err
	}
	d, err := state.finish()
	if err != nil {
		return Distribution{}, err
	}
	if _, err := blocks.Seek(0, io.SeekStart); err != nil {
		return Distribution{}, err
	}
	src.Reset(blocks)
	dst := bufio.NewWriter(w)
	meta := cp.metadata()
	if headers != nil {
		copy(meta, detachedDomain)
	}
	if _, err := dst.Write(meta); err != nil {
		return Distribution{}, err
	}
	if err := cp.state.write(dst); err != nil {
		return Distribution{}, err
	}
	pass := blockStream{out: dst, headersOut: headers}
	if err := pass.walk(src, cp.point, end); err != nil {
		return Distribution{}, err
	}
	if _, err := dst.Write(d.Root[:]); err != nil {
		return Distribution{}, err
	}
	return d, dst.Flush()
}

// VerifyTransition derives the mark and checks the claimed root. The caller
// must authenticate both the initial checkpoint and the first canonical
// header of the next epoch independently of the proof provider.
func VerifyTransition(
	proof io.Reader,
	trusted, end Hash,
) (Distribution, error) {
	return VerifyWithHeaders(proof, nil, trusted, end)
}

func verify(r, headers *bufio.Reader, trusted, end Hash) (Distribution, error) {
	expected := domain
	if headers != nil {
		expected = detachedDomain
	}
	prefix := make([]byte, len(expected))
	if _, err := io.ReadFull(r, prefix); err != nil ||
		!bytes.Equal(prefix, []byte(expected)) {
		return Distribution{}, ErrInvalid
	}
	cp, err := readCheckpoint(r, trusted)
	if err != nil {
		return Distribution{}, err
	}
	_, m, err := cp.point.profile()
	if err != nil {
		return Distribution{}, err
	}
	state := newReplay(cp, m)
	pass := blockStream{compact: true, apply: state, headersIn: headers}
	if err := pass.walk(r, cp.point, end); err != nil {
		return Distribution{}, err
	}
	d, err := state.finish()
	if err != nil {
		return Distribution{}, err
	}
	var root Hash
	if _, err := io.ReadFull(r, root[:]); err != nil {
		return Distribution{}, err
	}
	if root != d.Root {
		return Distribution{}, fmt.Errorf(
			"%w: derived root mismatch",
			ErrInvalid,
		)
	}
	if headers != nil {
		if err := endOfFile(headers); err != nil {
			return Distribution{}, err
		}
	}
	if err := endOfFile(r); err != nil {
		return Distribution{}, err
	}
	return d, nil
}
