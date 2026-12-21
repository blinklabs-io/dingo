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
	"context"
	"io"
	"os"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	shelleyera "github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func linkBlock(
	t *testing.T,
	era common.Era,
	p Point,
	txs ...ledger.Transaction,
) ledger.Block {
	t.Helper()
	_, m, err := p.linkProfile()
	require.NoError(t, err)
	b, err := fixtures.NewBlockBuilder(era).
		WithSlot(m.Boundary + 5).
		WithPreviousHash(p.Header).
		WithBlockNumber(p.Target).
		WithTransactions(txs...).
		Build()
	require.NoError(t, err)
	return b
}

func packageLink(t *testing.T, p Point, b ledger.Block, compress bool) []byte {
	t.Helper()
	var wire, src bytes.Buffer
	require.NoError(t, WriteBlock(&src, b.Cbor()))
	require.NoError(
		t,
		WriteLink(t.Context(), &wire, &src, p, b.Hash(), compress),
	)
	return wire.Bytes()
}

func TestConwayLinkBatch(t *testing.T) {
	t.Parallel()
	p := Point{Target: 556, Slot: 154396838, Header: Hash{7}}
	a := linkBlock(t, conway.EraConway, p)
	q := Point{Target: p.Target + 1, Slot: a.SlotNumber(), Header: a.Hash()}
	b := linkBlock(t, conway.EraConway, q)
	first := packageLink(t, p, a, false)
	last := packageLink(t, q, b, true)
	auth := func(ctx context.Context, end Hash, parts ...[]byte) (*ConwayRange, error) {
		var rs []io.Reader
		for _, part := range parts {
			rs = append(rs, bytes.NewReader(part))
		}
		return AuthenticateConway(ctx, p, end, rs...)
	}
	ctx := t.Context()
	staged, err := auth(ctx, b.Hash(), first, last)
	require.NoError(t, err)
	path := staged.file.Name()
	require.Equal(t, p, staged.Start())
	require.Equal(
		t,
		[]Point{q, {Target: 558, Slot: b.SlotNumber(), Header: b.Hash()}},
		staged.Boundaries(),
	)
	for _, block := range []ledger.Block{a, b} {
		raw, err := staged.Next()
		require.NoError(t, err)
		require.Equal(t, block.Cbor(), raw)
	}
	_, err = staged.Next()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, staged.Close())
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	// An internally valid alternative first link cannot splice into b.
	fork, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithSlot(a.SlotNumber() + 1).
		WithPreviousHash(p.Header).
		WithBlockNumber(p.Target).
		Build()
	require.NoError(t, err)
	bad := bytes.Clone(first)
	bad[len(bad)-1] ^= 1
	for _, parts := range [][][]byte{
		nil, {last}, {first}, {first, first, last}, {last, first}, {bad, last},
		{packageLink(t, p, fork, false), last},
		{append(bytes.Clone(first), 1), last}, {first, last[:len(last)-1]},
		{first, append(bytes.Clone(last), 0)},
	} {
		result, err := auth(ctx, b.Hash(), parts...)
		require.Error(t, err)
		require.Nil(t, result)
	}
	_, err = auth(ctx, a.Hash(), first, last)
	require.ErrorIs(t, err, ErrInvalid)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = auth(cancelled, b.Hash(), first, last)
	require.ErrorIs(t, err, context.Canceled)
}

func TestShelleyLinkCrossingBody(t *testing.T) {
	t.Parallel()
	original := NewShelleyChain(Hash{3})
	owner := Credential{Hash: PoolID{9}}
	addr := append([]byte{1}, make([]byte, 28)...)
	raw, err := cbor.Encode([]any{map[uint]any{
		0: []any{[]any{Hash{4}, 0}},
		1: []any{
			[]any{append(addr, owner.Hash[:]...), uint64(123)},
		}, 2: 3, 3: 9999999,
	}, map[uint]any{}, nil})
	require.NoError(t, err)
	tx, err := ledger.NewTransactionFromCbor(ledger.TxTypeShelley, raw)
	require.NoError(t, err)
	p := original.Point()
	b := linkBlock(t, shelleyera.EraShelley, p, tx)
	wire := packageLink(t, p, b, true)
	next, marks, err := original.Follow(
		t.Context(),
		b.Hash(),
		bytes.NewReader(wire),
	)
	require.NoError(t, err)
	require.Len(t, marks, 1)
	require.Equal(t, uint64(209), marks[0].Epoch)
	require.Empty(t, original.state.created)
	require.Len(t, next.state.created, 1)
	require.Equal(t, uint64(123), next.state.accounts[owner].amount)
	q := next.Point()
	c := linkBlock(t, shelleyera.EraShelley, q)
	second := packageLink(t, q, c, false)
	after, _, err := next.Follow(t.Context(), c.Hash(), bytes.NewReader(second))
	require.NoError(t, err)
	require.Equal(t, uint64(123), after.state.accounts[owner].amount)
	together, all, err := original.Follow(
		t.Context(),
		c.Hash(),
		bytes.NewReader(wire),
		bytes.NewReader(second),
	)
	require.NoError(t, err)
	require.Equal(t, after.Point(), together.Point())
	require.Len(t, all, 2)
	require.Equal(t, after.state.accounts, together.state.accounts)
	rejected, results, err := next.Follow(
		t.Context(),
		Hash{33},
		bytes.NewReader(second),
	)
	require.ErrorIs(t, err, ErrInvalid)
	require.Nil(t, rejected)
	require.Nil(t, results)
	require.Equal(t, q, next.Point())
	require.Equal(t, uint64(123), next.state.accounts[owner].amount)
	_, _, err = next.Follow(t.Context(), b.Hash(), bytes.NewReader(wire))
	require.Error(t, err)
	_, _, err = original.Follow(t.Context(), b.Hash(), bytes.NewReader(second))
	require.Error(t, err)
	invalid := Point{Target: 212, Slot: 5788800, Header: Hash{2}}
	require.Error(
		t,
		WriteLink(
			t.Context(),
			io.Discard,
			bytes.NewReader(nil),
			invalid,
			b.Hash(),
			false,
		),
	)
}

func TestShelleyLinkRotation(t *testing.T) {
	t.Parallel()
	r := NewShelleyChain(Hash{1}).state
	r.mark = Mark{Network: mainnet, Epoch: 209, Boundary: 4924800}
	a, b := PoolID{11}, PoolID{12}
	key := Credential{Hash: PoolID{7}}
	script := Credential{Tag: 1, Hash: key.Hash}
	r.pools[a] = bucket{Pool: a, Active: 1}
	r.pools[b] = bucket{Pool: b, Active: 1}
	r.history.registered[key] = true
	r.accounts[key] = &balance{delegated: true, pool: b, amount: 100}
	r.accounts[script] = &balance{delegated: true, pool: a, amount: 50}
	r.history.retirement[a] = 209
	r.history.refunds[a] = key
	r.mir[key] = 20
	other := Credential{Hash: PoolID{23}}
	r.mir[other] = 10
	d, err := r.rotateShelley()
	require.NoError(t, err)
	require.Equal(
		t,
		[]Entry{{Pool: a, Stake: 50}, {Pool: b, Stake: 120}},
		d.Entries,
	)
	require.False(t, r.accounts[script].delegated)
	require.NotContains(t, r.accounts, other)
	require.Empty(t, r.mir)
	r.mark.Epoch++
	r.mark.Boundary += epochLength
	d, err = r.rotateShelley()
	require.NoError(t, err)
	require.Equal(t, []Entry{{Pool: b, Stake: 500000120}}, d.Entries)
}

func TestLinkGenerationRejectsIncompleteInput(t *testing.T) {
	t.Parallel()
	p := Point{Target: 556, Slot: 154396838, Header: Hash{7}}
	a := linkBlock(t, conway.EraConway, p)
	var src bytes.Buffer
	require.NoError(t, WriteBlock(&src, a.Cbor()))
	valid := src.Bytes()
	require.Error(
		t,
		WriteLink(
			t.Context(),
			io.Discard,
			bytes.NewReader(valid),
			p,
			Hash{3},
			false,
		),
	)
	require.Error(
		t,
		WriteLink(
			t.Context(),
			io.Discard,
			bytes.NewReader(append(valid, 1)),
			p,
			a.Hash(),
			false,
		),
	)
	err := WriteLink(
		t.Context(),
		failWriter{},
		bytes.NewReader(valid),
		p,
		a.Hash(),
		true,
	)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}
