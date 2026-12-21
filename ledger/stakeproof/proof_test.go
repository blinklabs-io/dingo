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
	"encoding/json"
	"math"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func TestMerkle(t *testing.T) {
	t.Parallel()
	mark := Mark{Network: mainnet, Epoch: 209, Boundary: 4924800}
	var rows []Entry
	for n := range 36 {
		d, err := Commit(mark, rows)
		require.NoError(t, err)
		require.NoError(t, d.Verify(d.Root))
		reversed := slices.Clone(rows)
		slices.Reverse(reversed)
		canonical, err := Commit(mark, reversed)
		require.NoError(t, err)
		require.Equal(t, d, canonical)
		_, err = d.Prove(PoolID{99})
		require.ErrorIs(t, err, ErrPoolAbsent)
		for _, e := range rows {
			p, err := d.Prove(e.Pool)
			require.NoError(t, err)
			require.NoError(t, p.Verify(d.Root, e.Pool))
			require.Error(t, p.Verify(d.Root, PoolID{99}))
			for _, mutate := range []func(*Proof){
				func(p *Proof) { p.Network++ }, func(p *Proof) { p.Epoch++ },
				func(p *Proof) { p.Boundary++ }, func(p *Proof) { p.Index++ },
				func(p *Proof) { p.Count++ }, func(p *Proof) { p.Entry.Stake++ },
				func(p *Proof) { p.Total++ }, func(p *Proof) { p.Siblings = append(p.Siblings, Hash{}) },
			} {
				bad := p
				mutate(&bad)
				require.Error(t, bad.Verify(d.Root, e.Pool))
			}
			if len(p.Siblings) > 0 {
				p.Siblings[0][0] ^= 1
				require.Error(t, p.Verify(d.Root, e.Pool))
				p.Siblings = p.Siblings[1:]
				require.Error(t, p.Verify(d.Root, e.Pool))
			}
		}
		rows = append(rows, Entry{Pool: PoolID{byte(n)}, Stake: uint64(n)})
	}
	_, err := Commit(mark, []Entry{{}, {}})
	require.Error(t, err)
	_, err = Commit(
		mark,
		[]Entry{{Stake: math.MaxUint64}, {Pool: PoolID{2}, Stake: 1}},
	)
	require.Error(t, err)
}

func TestAuthenticatedLookups(t *testing.T) {
	t.Parallel()
	var rows []record
	for i := range 80 {
		rows = append(
			rows,
			record{Key: Hash{0, byte(2 * i)}, Value: [37]byte{byte(i + 1)}},
		)
	}
	tree, err := makeTrie(rows)
	require.NoError(t, err)
	for _, i := range []byte{0, 1, 40, 41, 255} {
		_, err := tree.lookup(Hash{0, i})
		require.NoError(t, err)
	}
	var w bytes.Buffer
	require.NoError(t, tree.write(&w))
	opened, err := readTrie(&w, -1)
	require.NoError(t, err)
	require.Equal(t, tree.hash, opened.hash)
	for _, i := range []byte{0, 1, 40, 41, 255} {
		want, err := tree.lookup(Hash{0, i})
		require.NoError(t, err)
		got, err := opened.lookup(Hash{0, i})
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err = opened.lookup(Hash{0, 88})
	require.Error(t, err)
}

func TestConwayTransition(t *testing.T) {
	t.Parallel()
	const boundary = 154828800
	a, b := PoolID{1}, PoolID{2}
	owner := Credential{Hash: PoolID{3}}
	script := Credential{Tag: 1, Hash: PoolID{3}}
	boot := Bootstrap{
		Point: Point{Target: 556, Slot: boundary - 100, Header: Hash{4}},
		Pools: []PoolID{a, b},
		Accounts: []Account{
			{Owner: owner, Pool: &a, Rewards: 5, Pending: 7},
			{Owner: script, Pool: &b, Pending: 2},
		},
		Outputs: []Output{
			{Tx: Hash{5}, Owner: owner, Coin: 100},
			{Tx: Hash{6}, Owner: script, Coin: 20},
		},
	}
	trusted, err := boot.Checkpoint()
	require.NoError(t, err)
	slices.Reverse(boot.Outputs)
	again, err := boot.Checkpoint()
	require.NoError(t, err)
	require.Equal(t, trusted, again)
	tx := func(body map[uint]any, valid bool) ledger.Transaction {
		raw, err := cbor.Encode([]any{body, map[uint]any{}, valid, nil})
		require.NoError(t, err)
		result, err := ledger.NewTransactionFromCbor(ledger.TxTypeConway, raw)
		require.NoError(t, err)
		return result
	}
	output := func(coin uint64) map[uint]any {
		addr := append([]byte{1}, make([]byte, 28)...)
		return map[uint]any{0: append(addr, owner.Hash[:]...), 1: coin}
	}
	reward := append([]byte{0xe1}, owner.Hash[:]...)
	valid := tx(map[uint]any{
		0: []any{[]any{Hash{5}, 0}}, 1: []any{output(90)}, 2: 15,
		4: []any{[]any{2, []any{0, owner.Hash}, b}},
		5: map[cbor.ByteString]uint64{cbor.NewByteString(reward): 5},
	}, true)
	invalid := tx(map[uint]any{
		0: []any{[]any{valid.Id(), 0}}, 1: []any{output(88)}, 2: 2,
		13: []any{[]any{Hash{6}, 0}}, 16: output(17), 17: 3,
	}, false)
	block, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithBlockNumber(10).
		WithSlot(boundary-30).
		WithPreviousHash(boot.Header).
		WithTransactions(valid, invalid).
		Build()
	require.NoError(t, err)
	next, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithBlockNumber(11).
		WithSlot(boundary + 1).
		WithPreviousHash(block.Hash()).
		WithTransactions(valid).
		Build()
	require.NoError(t, err)
	var src, wire bytes.Buffer
	require.NoError(t, WriteBlock(&src, block.Cbor()))
	require.NoError(t, WriteBlock(&src, next.Cbor()))
	d, err := Generate(bytes.NewReader(src.Bytes()), &boot, next.Hash(), &wire)
	require.NoError(t, err)
	// 90 change + 17 collateral return + 7 key reward + 2 script reward.
	require.Equal(t, []Entry{{Pool: a}, {Pool: b, Stake: 116}}, d.Entries)
	verified, err := VerifyTransition(
		bytes.NewReader(wire.Bytes()),
		trusted,
		next.Hash(),
	)
	require.NoError(t, err)
	require.Equal(t, d, verified)
	buf, err := json.Marshal(d)
	require.NoError(t, err)
	var result Distribution
	require.NoError(t, json.Unmarshal(buf, &result))
	require.NoError(t, result.Verify(verified.Root))
	boot.Accounts[0].Pending++
	different, err := boot.Checkpoint()
	require.NoError(t, err)
	_, err = VerifyTransition(
		bytes.NewReader(wire.Bytes()),
		different,
		next.Hash(),
	)
	require.Error(t, err)
	_, err = VerifyTransition(
		bytes.NewReader(wire.Bytes()),
		trusted,
		block.Hash(),
	)
	require.Error(t, err)
	data := wire.Bytes()
	for _, i := range []int{0, 30, 100, len(data) / 2, len(data) - 1} {
		corrupt := bytes.Clone(data)
		corrupt[i] ^= 1
		_, err := VerifyTransition(
			bytes.NewReader(corrupt),
			trusted,
			next.Hash(),
		)
		require.Error(t, err)
	}
	for _, bad := range [][]byte{data[:len(data)-1], append(bytes.Clone(data), 0)} {
		_, err := VerifyTransition(bytes.NewReader(bad), trusted, next.Hash())
		require.Error(t, err)
	}
	var skipped bytes.Buffer
	require.NoError(t, WriteBlock(&skipped, next.Cbor()))
	_, err = Generate(
		bytes.NewReader(skipped.Bytes()),
		&boot,
		next.Hash(),
		&wire,
	)
	require.Error(t, err)
}
