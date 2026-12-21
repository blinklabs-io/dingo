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
	"bytes"
	"io"
	"os"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

// This experiment measures only the output component of continuous
// Conway replay. An unresolved spend still needs the bootstrap ledger.
type carrySample struct {
	blocks, transactions, invalid int
	withdrawals, votes, proposals int
	created, local, unresolved    int
	previous                      []record
	live                          map[Hash][37]byte
}

func (s *carrySample) observe(
	tx *ledger.ConwayTransaction,
	prior map[Hash][37]byte,
) error {
	s.transactions++
	if tx.IsValid() {
		s.withdrawals += len(tx.Withdrawals())
		for _, actions := range tx.VotingProcedures() {
			s.votes += len(actions)
		}
		s.proposals += len(tx.ProposalProcedures())
	} else {
		s.invalid++
	}
	for _, in := range tx.Consumed() {
		k := ref{in.Id(), in.Index()}.key()
		if _, ok := s.live[k]; ok {
			delete(s.live, k)
			s.local++
		} else if value, ok := prior[k]; ok {
			s.previous = append(s.previous, record{k, value})
			delete(prior, k)
		} else {
			s.unresolved++
		}
	}
	for _, out := range tx.Produced() {
		k := ref{out.Id.Id(), out.Id.Index()}.key()
		amount := out.Output.Amount()
		if amount == nil || !amount.IsUint64() {
			return ErrInvalid
		}
		var v [37]byte
		order.PutUint64(v[:], amount.Uint64())
		// A non-staking output can still supply collateral. Its opening
		// must be distinguishable from absence in a different batch.
		v[8] = 2
		addr := out.Output.Address()
		if c, ok := addr.StakeCredential(); ok {
			owner := credential(c)
			v[8] = owner.Tag
			copy(v[9:], owner.Hash[:])
		}
		s.live[k] = v
		s.created++
	}
	return nil
}

// Unlike a single mark, the next interval needs the crossing body's effects.
func packCarry(
	t testing.TB,
	src *io.SectionReader,
	start Point,
	end Hash,
	dst io.Writer,
) {
	t.Helper()
	_, err := src.Seek(0, io.SeekStart)
	require.NoError(t, err)
	w, err := (Encoding{Zstd: true}).writer(dst)
	require.NoError(t, err)
	visit := func(_ uint64, _ bool, b *blockProof, _ []byte) error {
		encoded, err := cbor.Encode(b)
		if err != nil {
			return err
		}
		return WriteBlock(w, encoded)
	}
	next, err := walkLink(t.Context(), src, start, nil, visit)
	require.NoError(t, err)
	require.Equal(t, end, next.Header)
	require.NoError(t, w.Close())
}

func TestCarryCollateral(t *testing.T) {
	t.Parallel()
	address := append([]byte{0x61}, make([]byte, 28)...)
	input, collateral := Hash{1}, Hash{2}
	raw, err := cbor.Encode(map[uint]any{
		0:  []any{[]any{input, 0}},
		1:  []any{map[uint]any{0: address, 1: 8}},
		2:  2,
		13: []any{[]any{collateral, 0}},
		16: map[uint]any{0: address, 1: 7},
		17: 3,
	})
	require.NoError(t, err)
	var tx ledger.ConwayTransaction
	_, err = cbor.DecodeUntrustedExact(raw, &tx.Body)
	require.NoError(t, err)
	var value [37]byte
	order.PutUint64(value[:], 10)
	value[8] = 2
	prior := map[Hash][37]byte{
		ref{input, 0}.key():      value,
		ref{collateral, 0}.key(): value,
	}
	sample := carrySample{live: make(map[Hash][37]byte)}
	require.NoError(t, sample.observe(&tx, prior))
	require.Len(t, prior, 1)
	require.Contains(t, prior, ref{input, 0}.key())
	require.Equal(
		t,
		[]record{{ref{collateral, 0}.key(), value}},
		sample.previous,
	)
	order.PutUint64(value[:], 7)
	require.Equal(
		t,
		map[Hash][37]byte{ref{tx.Id(), 1}.key(): value},
		sample.live,
	)
}

func BenchmarkConwayCompact(b *testing.B) {
	for _, i := range []interval{conwayRange, nextConway} {
		b.Run(i.file, func(b *testing.B) {
			src, start := linkSource(b, i)
			end := digest(b, i.end)
			dst, err := os.CreateTemp(b.TempDir(), "compact")
			require.NoError(b, err)
			defer dst.Close()
			for b.Loop() {
				rewind(b, dst)
				packCarry(b, src, start, end, dst)
			}
			size, err := dst.Seek(0, io.SeekCurrent)
			require.NoError(b, err)
			b.ReportMetric(float64(size), "evidence-B")
		})
	}
}

type carryFile struct {
	file  *os.File
	start Point
	end   Hash
}

func prepareCarry(t testing.TB, i interval) carryFile {
	t.Helper()
	src, start := linkSource(t, i)
	end := digest(t, i.end)
	dst, err := os.CreateTemp(t.TempDir(), "compact")
	require.NoError(t, err)
	t.Cleanup(func() { _ = dst.Close() })
	packCarry(t, src, start, end, dst)
	return carryFile{dst, start, end}
}

func (f carryFile) scan(t testing.TB, prior map[Hash][37]byte) carrySample {
	t.Helper()
	rewind(t, f.file)
	r, closeStream, err := openStream(f.file)
	require.NoError(t, err)
	defer closeStream()
	typ, mark, err := f.start.linkProfile()
	require.NoError(t, err)
	s := carrySample{live: make(map[Hash][37]byte)}
	prev, slot := f.start.Header, f.start.Slot
	for slot < mark.Boundary {
		frame, err := readFrame(r)
		require.NoError(t, err)
		var block blockProof
		require.NoError(t, block.decode(frame, typ, true))
		h, err := block.extends(typ, prev, slot)
		require.NoError(t, err)
		if len(block.Invalid) == 0 || block.bodyHash() != h.BlockBodyHash() {
			t.Fatal(ErrInvalid)
		}
		prev, slot = blake2b.Sum256(block.Header), h.SlotNumber()
		s.blocks++
		var bodies []ledger.ConwayTransactionBody
		var invalid []uint
		_, err = cbor.DecodeUntrustedExact(block.Bodies, &bodies)
		require.NoError(t, err)
		_, err = cbor.DecodeUntrustedExact(block.Invalid, &invalid)
		require.NoError(t, err)
		failed := make([]bool, len(bodies))
		for _, j := range invalid {
			if j >= uint(len(failed)) || failed[j] {
				t.Fatal(ErrInvalid)
			}
			failed[j] = true
		}
		for j := range bodies {
			tx := ledger.ConwayTransaction{
				Body:      bodies[j],
				TxIsValid: !failed[j],
			}
			if err := s.observe(&tx, prior); err != nil {
				t.Fatal(err)
			}
		}
	}
	require.NoError(t, endOfFile(r))
	require.Equal(t, f.end, prev)
	require.Equal(t, s.created, s.local+len(s.live))
	return s
}

// The second scan has removed spent outputs from the first map by now.
// Count the rows at each original boundary from creations and local spends.
func (s carrySample) report(b *testing.B, prefix string) {
	for name, n := range map[string]int{
		"blocks": s.blocks, "txs": s.transactions, "invalid": s.invalid,
		"withdrawals": s.withdrawals, "votes": s.votes, "proposals": s.proposals,
		"created": s.created, "within": s.local, "prior": len(s.previous),
		"older": s.unresolved, "live": s.created - s.local,
	} {
		b.ReportMetric(float64(n), prefix+name)
	}
}

func BenchmarkConwayCarry(b *testing.B) {
	first := prepareCarry(b, conwayRange)
	second := prepareCarry(b, nextConway)
	require.Equal(b, first.end, second.start.Header)
	var left, right carrySample
	for b.Loop() {
		left = first.scan(b, nil)
		right = second.scan(b, left.live)
	}
	left.report(b, "555-")
	right.report(b, "556-")
}

func BenchmarkConwayOpenings(b *testing.B) {
	first := prepareCarry(b, conwayRange).scan(b, nil)
	rows := make([]record, 0, len(first.live))
	for k, v := range first.live {
		rows = append(rows, record{k, v})
	}
	spends := prepareCarry(b, nextConway).scan(b, first.live).previous
	require.NotEmpty(b, spends)
	require.Equal(b, len(rows), len(spends)+len(first.live))
	buildIndex := func(b *testing.B) *trie {
		tree, err := makeTrie(slices.Clone(rows), nil)
		require.NoError(b, err)
		return tree
	}
	b.Run("build", func(b *testing.B) {
		for b.Loop() {
			buildIndex(b)
		}
		b.ReportMetric(float64(len(rows)), "outputs")
	})
	index := buildIndex(b)
	var buf bytes.Buffer
	prove := func(b *testing.B) {
		buf.Reset()
		tree := *index
		for _, spend := range spends {
			if _, err := tree.lookup(spend.Key); err != nil {
				b.Fatal(err)
			}
		}
		w, err := (Encoding{Zstd: true}).writer(&buf)
		require.NoError(b, err)
		require.NoError(b, tree.write(w))
		require.NoError(b, w.Close())
	}
	b.Run("prove", func(b *testing.B) {
		for b.Loop() {
			prove(b)
		}
		b.ReportMetric(float64(len(spends)), "openings")
		b.ReportMetric(float64(buf.Len()), "proof-B")
	})
	if buf.Len() == 0 {
		prove(b)
	}
	b.Run("verify", func(b *testing.B) {
		for b.Loop() {
			r, closeStream, err := openStream(bytes.NewReader(buf.Bytes()))
			require.NoError(b, err)
			tree, err := readTrie(r, -1)
			require.NoError(b, err)
			require.NoError(b, endOfFile(r))
			closeStream()
			require.Equal(b, index.hash, tree.hash)
			for _, spend := range spends {
				v, err := tree.lookup(spend.Key)
				if err != nil || v != spend.Value || v == ([37]byte{}) {
					b.Fatal("missing or incorrect output")
				}
			}
		}
	})
}
