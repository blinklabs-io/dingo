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

package continuous

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

const (
	bootstrap = "ade01acfd37a759479ce1465846b6d56f3aec00eb82f7f59f628460ac201b656"
	header3   = "199daa8a784e9af13a6053de9627a2bb7a9b952682cf41e9df20716ff20ebe98"
	header4   = "b17a63e088164eafc75961feb4cd702215f6445e1ed42e185930b146500637af"
)

func digest(t testing.TB, s string) stakeproof.Hash {
	t.Helper()
	var h stakeproof.Hash
	require.NoError(t, h.UnmarshalText([]byte(s)))
	return h
}

func devnet(t testing.TB) (*cardano.CardanoNodeConfig, []byte, []byte, []byte) {
	t.Helper()
	cfg, err := cardano.NewCardanoNodeConfigFromFile(
		"../testdata/continuous/config.json",
	)
	require.NoError(t, err)
	read := func(path string) []byte {
		b, err := os.ReadFile("../testdata/" + path)
		require.NoError(t, err)
		return b
	}
	return cfg, read(
			"continuous/start.zst",
		), read(
			"devnet-3/link.zst",
		), read(
			"continuous/to-4.zst",
		)
}

// The relay captured the expected roots independently after each boundary.
// No observation from the relay between them is an input to the batch.
func TestContinuousDevNet(t *testing.T) {
	t.Parallel()
	cfg, start, a, b := devnet(t)
	ctx := t.Context()
	var both, mid, finish bytes.Buffer
	all, err := Verify(
		ctx,
		cfg,
		bytes.NewReader(start),
		digest(t, bootstrap),
		digest(t, header4),
		&both,
		bytes.NewReader(a),
		bytes.NewReader(b),
	)
	require.NoError(t, err)
	require.Len(t, all.Distributions, 2)
	require.NoError(
		t,
		all.Distributions[0].Verify(
			digest(
				t,
				"f9e035df657a6467b7fbe1f91859a0de6512ac7699e4962a963829feeced278e",
			),
		),
	)
	require.NoError(
		t,
		all.Distributions[1].Verify(
			digest(
				t,
				"0f34e5f10440cef1053b59d4bcbbc10199ad600bb6b245e397e0411df54f7a61",
			),
		),
	)
	first, err := Verify(
		ctx,
		cfg,
		bytes.NewReader(start),
		digest(t, bootstrap),
		digest(t, header3),
		&mid,
		bytes.NewReader(a),
	)
	require.NoError(t, err)
	require.Equal(
		t,
		stakeproof.Hash(blake2b.Sum256(mid.Bytes())),
		first.Next.Digest,
	)
	require.Equal(t, uint64(362), first.Next.Slot)
	second, err := Verify(
		ctx,
		cfg,
		&mid,
		first.Next.Digest,
		digest(t, header4),
		&finish,
		bytes.NewReader(b),
	)
	require.NoError(t, err)
	require.Equal(t, first.Distributions[0], all.Distributions[0])
	require.Equal(t, second.Distributions[0], all.Distributions[1])
	require.Equal(t, uint64(5), second.Next.Target)
	require.Equal(t, uint64(480), second.Next.Slot)
	require.Equal(t, second.Next, all.Next)
	require.Equal(t, both.Bytes(), finish.Bytes())

	// Advance until a reward round needs mark 3, the first snapshot
	// calculated locally. The epoch 4 producer is from the real relay.
	h, _ := openState(t, both.Bytes(), all.Next.Digest)
	_, state, h, _ := advance(t, cfg, both.Bytes(), h, block(t, h.Tip, 600))
	// RUPD starts only when a block ticks after the stability window.
	tick := block(t, h.Tip, 712)
	nextTip := stakeproof.Anchor{
		Header: tick.Hash(),
		Number: tick.BlockNumber(),
	}
	_, _, _, set := advance(t, cfg, state, h, tick, block(t, nextTip, 720))
	round, credited, err := set.RewardRound(3, nil)
	require.NoError(t, err)
	require.True(t, credited)
	require.Equal(t, uint64(720), round.BoundarySlot)
}

func TestRejectDisconnectedOrIncomplete(t *testing.T) {
	t.Parallel()
	cfg, start, a, b := devnet(t)
	h := digest(t, bootstrap)
	end := digest(t, header4)
	check := func(ctx context.Context, src []byte, trusted, anchor stakeproof.Hash, parts ...[]byte) {
		t.Helper()
		links := make([]io.Reader, len(parts))
		for i, p := range parts {
			links[i] = bytes.NewReader(p)
		}
		var out bytes.Buffer
		result, err := Verify(
			ctx,
			cfg,
			bytes.NewReader(src),
			trusted,
			anchor,
			&out,
			links...)
		require.Error(t, err)
		require.Empty(t, result)
		require.Empty(t, out.Bytes())
	}
	ctx := t.Context()
	check(ctx, start, h, end)
	check(ctx, start, h, end, b)
	check(ctx, start, h, end, a, a)
	check(ctx, start, h, end, a, b[:len(b)-1])
	bad := bytes.Clone(b)
	bad[len(bad)/2] ^= 1
	check(ctx, start, h, end, a, bad)
	check(ctx, start, h, digest(t, header3), a, b)
	check(ctx, start[:len(start)-1], h, end, a, b)
	check(ctx, a, blake2b.Sum256(a), end, a, b)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	check(canceled, start, h, end, a, b)
	cfg.ShelleyGenesisHash = "different"
	check(ctx, start, h, end, a, b)
}

func openState(
	t *testing.T,
	data []byte,
	d stakeproof.Hash,
) (stakeproof.Continuation, *utxoset.Set) {
	t.Helper()
	var header stakeproof.Continuation
	var set *utxoset.Set
	err := stakeproof.ReadContinuation(
		t.Context(),
		bytes.NewReader(data),
		d,
		func(s stakeproof.Continuation, r io.Reader) error {
			var err error
			header = s
			set, err = utxoset.OpenStakeProjection(
				t.Context(),
				filepath.Join(t.TempDir(), "state"),
				r,
			)
			return err
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, set.Close()) })
	return header, set
}

func makeTx(t *testing.T, valid bool, body map[uint]any) gledger.Transaction {
	t.Helper()
	raw, err := cbor.Encode([]any{body, map[uint]any{}, valid, nil})
	require.NoError(t, err)
	tx, err := gledger.NewTransactionFromCbor(gledger.TxTypeConway, raw)
	require.NoError(t, err)
	return tx
}

func block(
	t *testing.T,
	prev stakeproof.Anchor,
	slot uint64,
	txs ...gledger.Transaction,
) gledger.Block {
	t.Helper()
	b, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithPreviousHash(prev.Header).
		WithSlot(slot).
		WithBlockNumber(prev.Number + 1).
		WithTransactions(txs...).
		Build()
	require.NoError(t, err)
	return b
}

func advance(
	t *testing.T,
	cfg *cardano.CardanoNodeConfig,
	src []byte,
	at stakeproof.Continuation,
	blocks ...gledger.Block,
) (stakeproof.Distribution, []byte, stakeproof.Continuation, *utxoset.Set) {
	t.Helper()
	var raw, link, next bytes.Buffer
	for _, b := range blocks {
		require.NoError(t, stakeproof.WriteBlock(&raw, b.Cbor()))
	}
	end := blocks[len(blocks)-1].Hash()
	require.NoError(
		t,
		stakeproof.WriteCompactLink(t.Context(), &link, &raw, at.At, end),
	)
	r, err := Verify(
		t.Context(),
		cfg,
		bytes.NewReader(src),
		blake2b.Sum256(src),
		end,
		&next,
		&link,
	)
	require.NoError(t, err)
	h, s := openState(t, next.Bytes(), r.Next.Digest)
	return r.Distributions[0], next.Bytes(), h, s
}

func TestCarryCrossingAndPostSnapshotEffects(t *testing.T) {
	t.Parallel()
	cfg, src, _, _ := devnet(t)
	h, _ := openState(t, src, digest(t, bootstrap))
	input := digest(
		t,
		"13e8162e52126f33d57b13fc6dac9ddc7c515a6ef6d5b419864e29db082feb1e",
	)
	key, err := hex.DecodeString(
		"906078325f5ffe57866281a5cf5b612af4bbff0a700f546df2208b88",
	)
	require.NoError(t, err)
	addr := append(make([]byte, 29), key...)
	reward := append([]byte{0xe0}, key...)
	pool := bytes.Repeat([]byte{77}, 28)
	drep := bytes.Repeat([]byte{78}, 28)
	tx := makeTx(t, true, map[uint]any{
		0: []any{[]any{input[:], 0}},
		1: []any{[]any{addr, 598_999_799_900}},
		2: 200_000,
		4: []any{
			[]any{
				3,
				pool,
				make([]byte, 32),
				0,
				0,
				cbor.Tag{Number: 30, Content: []uint64{0, 1}},
				reward,
				[]any{},
				[]any{},
				nil,
			},
			[]any{16, []any{0, drep}, 500_000_000, nil},
			[]any{9, []any{0, key}, []any{0, drep}},
		},
		20: []any{
			[]any{
				100_000_000_000,
				reward,
				[]any{6},
				[]any{"https://example.org", make([]byte, 32)},
			},
		},
		22: 100,
	})
	crossing := block(t, h.Tip, 362, tx)
	mark, src, h, s := advance(t, cfg, src, h, crossing)
	// The mark precedes the crossing transaction. The returned state
	// must already contain its spend, deposit and governance changes.
	require.Len(t, mark.Entries, 3)
	require.GreaterOrEqual(t, mark.Total, uint64(2_100_000_000_000))
	_, found, err := s.Get(input[:], 0)
	require.NoError(t, err)
	require.False(t, found)
	id := tx.Id()
	_, found, err = s.Get(id[:], 0)
	require.NoError(t, err)
	require.True(t, found)
	p, err := s.PoolState(pool)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.NotNil(t, p.DepositHeld)
	require.Equal(t, uint64(500_000_000), *p.DepositHeld)
	linked, err := s.DRepLinkLive(
		models.NewStakeCredentialRef(0, drep),
		models.NewStakeCredentialRef(0, key),
	)
	require.NoError(t, err)
	require.True(t, linked)
	proposal, err := s.ProposalAt(id[:], 0, nil)
	require.NoError(t, err)
	require.NotNil(t, proposal)
	require.Equal(t, uint64(3), proposal.ProposedEpoch)
	donations, err := s.NetworkDonations()
	require.NoError(t, err)
	require.Len(t, donations, 1)
	require.Equal(t, uint64(100), donations[0].Amount)
	spend := makeTx(t, true, map[uint]any{
		0: []any{[]any{id[:], 0}},
		1: []any{[]any{addr, 598_999_599_900}},
		2: 200_000,
		4: []any{[]any{4, pool, 4}},
	})
	retire := block(t, h.Tip, 477, spend)
	boundary := block(
		t,
		stakeproof.Anchor{Header: retire.Hash(), Number: retire.BlockNumber()},
		480,
	)
	mark, src, h, s = advance(t, cfg, src, h, retire, boundary)
	require.Len(t, mark.Entries, 4)
	p, err = s.PoolState(pool)
	require.NoError(t, err)
	require.Nil(t, p)
	credits, err := s.PostSnapshotCredits(480, nil)
	require.NoError(t, err)
	// A no-confidence action already present at bootstrap was ratified
	// at 360 and enacted at 480. Both deposits return after this mark.
	action := digest(
		t,
		"9294f407e640262c33ea529aca55aacb95bdfb971231d4d3c47d2c2150f4ec4e",
	)
	enacted, err := s.ProposalAt(action[:], 0, nil)
	require.NoError(t, err)
	require.NotNil(t, enacted)
	require.NotNil(t, enacted.EnactedEpoch)
	require.Equal(t, uint64(4), *enacted.EnactedEpoch)
	require.Len(t, credits, 2)
	require.Equal(t, enacted.ReturnAddress[1:], credits[0].Ref.Key)
	require.Equal(t, uint64(100_000_000_000), credits[0].Amount)
	require.Equal(t, uint64(500_000_000), credits[1].Amount)
	require.Equal(t, key, credits[1].Ref.Key)
	_, found, err = s.Get(id[:], 0)
	require.NoError(t, err)
	require.False(t, found)
	for epoch := uint64(2); epoch <= 4; epoch++ {
		snap, err := s.RewardSnapshotRow(epoch, "mark", nil)
		require.NoError(t, err)
		require.NotNil(t, snap)
		require.True(t, snap.Authoritative)
	}
	after, _, _, _ := advance(t, cfg, src, h, block(t, h.Tip, 600))
	require.Len(t, after.Entries, 3)
	require.Equal(t, mark.Total+100_500_000_000, after.Total)
}

func BenchmarkContinuousDevNet(b *testing.B) {
	cfg, start, a, link := devnet(b)
	trusted, end := digest(b, bootstrap), digest(b, header4)
	var out bytes.Buffer
	for b.Loop() {
		out.Reset()
		r, err := Verify(
			b.Context(),
			cfg,
			bytes.NewReader(start),
			trusted,
			end,
			&out,
			bytes.NewReader(a),
			bytes.NewReader(link),
		)
		require.NoError(b, err)
		require.Len(b, r.Distributions, 2)
	}
	b.ReportMetric(float64(out.Len()), "checkpoint-B")
}

func TestCarryCollateralReturn(t *testing.T) {
	t.Parallel()
	cfg, src, _, _ := devnet(t)
	h, _ := openState(t, src, digest(t, bootstrap))
	input := digest(
		t,
		"13e8162e52126f33d57b13fc6dac9ddc7c515a6ef6d5b419864e29db082feb1e",
	)
	collateral := digest(
		t,
		"4251dbbdd217089954e60250f881c2040c8807b395fd9a1cdeb181614443c42d",
	)
	addr := append([]byte{0x60}, make([]byte, 28)...)
	tx := makeTx(t, false, map[uint]any{
		0:  []any{[]any{input[:], 0}},
		1:  []any{[]any{addr, 699_999_800_000}},
		2:  200_000,
		13: []any{[]any{collateral[:], 0}},
		16: []any{addr, 699_999_500_000},
		17: 500_000,
	})
	_, src, h, s := advance(t, cfg, src, h, block(t, h.Tip, 362, tx))
	id := tx.Id()
	check := func(s *utxoset.Set, key stakeproof.Hash, index uint32, expected bool) {
		t.Helper()
		_, found, err := s.Get(key[:], index)
		require.NoError(t, err)
		require.Equal(t, expected, found)
	}
	check(s, input, 0, true)
	check(s, collateral, 0, false)
	check(s, id, 0, false)
	check(s, id, 1, true)
	spend := makeTx(t, true, map[uint]any{
		0: []any{[]any{id[:], 1}},
		1: []any{[]any{addr, 699_999_300_000}},
		2: 200_000,
	})
	_, _, _, s = advance(t, cfg, src, h, block(t, h.Tip, 480, spend))
	check(s, id, 1, false)
	check(s, spend.Id(), 0, true)
}

func TestIncompleteStakeState(t *testing.T) {
	t.Parallel()
	cfg, src, _, _ := devnet(t)
	h, _ := openState(t, src, digest(t, bootstrap))
	missing := bytes.Repeat([]byte{0xab}, 32)
	tx := makeTx(t, true, map[uint]any{
		0: []any{[]any{missing, 0}},
		1: []any{},
		2: 200_000,
	})
	b := block(t, h.Tip, 362, tx)
	var raw, link, out bytes.Buffer
	require.NoError(t, stakeproof.WriteBlock(&raw, b.Cbor()))
	require.NoError(
		t,
		stakeproof.WriteCompactLink(t.Context(), &link, &raw, h.At, b.Hash()),
	)
	r, err := Verify(
		t.Context(),
		cfg,
		bytes.NewReader(src),
		digest(t, bootstrap),
		b.Hash(),
		&out,
		&link,
	)
	require.Error(t, err)
	require.Empty(t, r)
	require.Empty(t, out.Bytes())
}

func TestLateFirstBlockAfterRestart(t *testing.T) {
	t.Parallel()
	cfg, src, _, _ := devnet(t)
	start, _ := openState(t, src, digest(t, bootstrap))
	tick := block(t, start.Tip, 355)
	before := stakeproof.Anchor{Header: tick.Hash(), Number: tick.BlockNumber()}
	// Supply enough fees in epoch 3 to cover the previous fee seed
	// when the ledger replays the prior round.
	input := digest(
		t,
		"13e8162e52126f33d57b13fc6dac9ddc7c515a6ef6d5b419864e29db082feb1e",
	)
	addr := append([]byte{0x60}, make([]byte, 28)...)
	spend := makeTx(t, true, map[uint]any{
		0: []any{[]any{input[:], 0}},
		1: []any{[]any{addr, 699_999_800_000}},
		2: 200_000,
	})
	// On this DevNet the reward stability window ends at 360 + 100.
	// Crossing one slot later reuses the previous calculation at 480.
	for _, slot := range []uint64{460, 461} {
		_, state, h, _ := advance(
			t,
			cfg,
			src,
			start,
			tick,
			block(t, before, slot),
		)
		require.Equal(t, slot, h.First.Slot)
		require.Equal(t, uint64(355), h.Previous.Slot)
		last := block(t, h.Tip, 477, spend)
		tip := stakeproof.Anchor{
			Header: last.Hash(),
			Number: last.BlockNumber(),
		}
		_, _, _, s := advance(t, cfg, state, h, last, block(t, tip, 480))
		_, ordinary, err := s.RewardRound(1, nil)
		require.NoError(t, err)
		require.Equal(t, slot == 460, ordinary, "first slot %d", slot)
	}
}
