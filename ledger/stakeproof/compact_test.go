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
	"fmt"
	"io"
	"math/big"
	"os"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

func compactFixture(boot Bootstrap) CompactSource {
	return CompactSource{
		Basis: CompactBasis{
			At: CompactPoint{
				Point:   boot.Point,
				Network: mainnet,
				Start:   154396800,
				Length:  epochLength,
			},
			Window: 172800, Snapshot: boot.Target - 3, Pools: boot.Pools,

			MonetaryExpansion: big.NewRat(3, 1000),
			TreasuryExpansion: big.NewRat(1, 5),
			Decentralization:  big.NewRat(0, 1),
			PledgeInfluence:   big.NewRat(3, 10),
			ActiveSlotsCoeff:  big.NewRat(1, 20),
			OptimalPoolCount:  500,
			MaxLovelaceSupply: 45_000_000_000_000_000, ProtocolMajorVersion: 10,
		},
		Accounts: func(yield func(Account) error) error {
			for _, a := range boot.Accounts {
				if err := yield(a); err != nil {
					return err
				}
			}
			return nil
		},
		Outputs: func(yield func(Output) error) error {
			for _, o := range boot.Outputs {
				if err := yield(o); err != nil {
					return err
				}
			}
			return nil
		},
		Members: func(PoolID, func(Credential, uint64, bool) error) error { return nil },
	}
}

func checkCompactTransactions(
	t *testing.T,
	boot Bootstrap,
	blocks []byte,
	end Hash,
) {
	t.Helper()
	ctx := t.Context()
	boot.Accounts = slices.Clone(boot.Accounts)
	boot.Outputs = slices.Clone(boot.Outputs)
	slices.SortFunc(
		boot.Outputs,
		func(a, b Output) int { return bytes.Compare(a.Tx[:], b.Tx[:]) },
	)
	for i := range boot.Accounts {
		boot.Accounts[i].Pending = 0
	}
	src := compactFixture(boot)
	var checkpoint, link bytes.Buffer
	digest, err := WriteCompactCheckpoint(&checkpoint, src)
	require.NoError(t, err)
	require.NoError(
		t,
		WriteCompactLink(
			ctx,
			&link,
			bytes.NewReader(blocks),
			src.Basis.At,
			end,
		),
	)
	verify := func(state, evidence []byte, trusted, endpoint Hash) (Distribution, error) {
		return VerifyCompact(
			ctx,
			bytes.NewReader(state),
			trusted,
			endpoint,
			bytes.NewReader(evidence),
		)
	}
	state, evidence := checkpoint.Bytes(), link.Bytes()
	got, err := verify(state, evidence, digest, end)
	require.NoError(t, err)
	// The invalid transaction leaves the 90-lovelace regular input
	// untouched and only replaces the script's collateral with 17.
	require.Equal(
		t,
		[]Entry{{Pool: boot.Pools[0]}, {Pool: boot.Pools[1], Stake: 107}},
		got.Entries,
	)
	require.NoError(t, got.Verify(got.Root))
	for _, tc := range []struct {
		state, link []byte
		digest, end Hash
	}{
		{state, evidence, Hash{1}, end},
		{state, evidence, digest, Hash{1}},
		{state[:len(state)-1], evidence, digest, end},
		{state, evidence[:len(evidence)-1], digest, end},
		{state, append(bytes.Clone(evidence), 1), digest, end},
		{state, blocks, digest, end},
	} {
		d, err := verify(tc.state, tc.link, tc.digest, tc.end)
		require.Error(t, err)
		require.Empty(t, d)
	}
	ctxCancel, cancel := context.WithCancel(ctx)
	cancel()
	_, err = VerifyCompact(
		ctxCancel,
		bytes.NewReader(state),
		digest,
		end,
		bytes.NewReader(evidence),
	)
	require.ErrorIs(t, err, context.Canceled)
	boot.Outputs = boot.Outputs[:1]
	var missing bytes.Buffer
	id, err := WriteCompactCheckpoint(&missing, compactFixture(boot))
	require.NoError(t, err)
	_, err = verify(missing.Bytes(), evidence, id, end)
	require.ErrorContains(t, err, "input missing")
	boot.Accounts[0].Rewards = 0
	var empty bytes.Buffer
	id, err = WriteCompactCheckpoint(&empty, compactFixture(boot))
	require.NoError(t, err)
	_, err = verify(empty.Bytes(), evidence, id, end)
	require.ErrorContains(t, err, "withdrawal")
}

// The two independent checkpoints came from a relay on the accelerated
// all-Dingo DevNet. Each expected root was checked against MarkDistribution
// on the relay after the corresponding boundary.
func TestCompactDevNetMarks(t *testing.T) {
	t.Parallel()
	for _, v := range []struct {
		epoch, total          uint64
		checkpoint, end, root string
	}{
		{epoch: 3, total: 2100119073393,
			checkpoint: "46b982f4bc6571276339695c2adda162a25e143341460c0f387f15e63df57ab8",
			end:        "199daa8a784e9af13a6053de9627a2bb7a9b952682cf41e9df20716ff20ebe98",
			root:       "f9e035df657a6467b7fbe1f91859a0de6512ac7699e4962a963829feeced278e",
		},
		{epoch: 4, total: 2100184082656,
			checkpoint: "eddb565a1e2f1f47978eec7d186111916869be998071ca9218092ad0ef018b7f",
			end:        "b17a63e088164eafc75961feb4cd702215f6445e1ed42e185930b146500637af",
			root:       "0f34e5f10440cef1053b59d4bcbbc10199ad600bb6b245e397e0411df54f7a61",
		},
	} {
		t.Run(fmt.Sprint(v.epoch), func(t *testing.T) {
			t.Parallel()
			dir := fmt.Sprintf("testdata/devnet-%d/", v.epoch)
			state, err := os.ReadFile(dir + "checkpoint.zst")
			require.NoError(t, err)
			link, err := os.ReadFile(dir + "link.zst")
			require.NoError(t, err)
			got, err := VerifyCompact(
				t.Context(),
				bytes.NewReader(state),
				digest(t, v.checkpoint),
				digest(t, v.end),
				bytes.NewReader(link),
			)
			require.NoError(t, err)
			require.Equal(t, v.epoch, got.Epoch)
			require.Equal(t, v.total, got.Total)
			require.Len(t, got.Entries, 3)
			require.NoError(t, got.Verify(digest(t, v.root)))
		})
	}
}

func TestCompactRewardWindow(t *testing.T) {
	t.Parallel()
	pool := PoolID{1}
	key := Credential{Hash: PoolID{2}}
	const amount = 20_000_000_000_000
	for _, offset := range []uint64{172800, 172801} {
		src := compactFixture(Bootstrap{
			Point: Point{
				Target: 556,
				Slot:   154396800 + offset,
				Header: Hash{3},
			},
			Pools:    []PoolID{pool},
			Accounts: []Account{{Owner: key, Pool: &pool, Rewards: 4}},
		})
		b := &src.Basis
		b.Reserves = 7_000_000_000_000_000
		b.Blocks = 21600
		b.Active = amount
		b.Frozen = []FrozenPool{
			{
				ID:       pool,
				Account:  key,
				Margin:   big.NewRat(1, 2),
				Stake:    amount,
				Members:  1,
				Produced: 20,
			},
		}
		src.Members = func(_ PoolID, yield func(Credential, uint64, bool) error) error { return yield(key, amount, false) }
		block := linkBlock(t, conway.EraConway, b.At.Point)
		var blocks, link, state bytes.Buffer
		require.NoError(t, WriteBlock(&blocks, block.Cbor()))
		require.NoError(
			t,
			WriteCompactLink(t.Context(), &link, &blocks, b.At, block.Hash()),
		)
		id, err := WriteCompactCheckpoint(&state, src)
		require.NoError(t, err)
		d, err := VerifyCompact(
			t.Context(),
			bytes.NewReader(state.Bytes()),
			id,
			block.Hash(),
			bytes.NewReader(link.Bytes()),
		)
		require.NoError(t, err)
		if offset == b.Window {
			require.Equal(t, uint64(4), d.Total)
		} else {
			require.Greater(t, d.Total, uint64(4))
		}
		b.Frozen[0].Members++
		_, err = WriteCompactCheckpoint(io.Discard, src)
		require.Error(t, err)
	}
}

func TestCompactExportRejectsIncompleteState(t *testing.T) {
	t.Parallel()
	boot := Bootstrap{
		Point:   Point{Target: 556, Slot: 154396820, Header: Hash{1}},
		Outputs: []Output{{Tx: Hash{4}, Coin: 5}, {Tx: Hash{4}, Coin: 6}},
	}
	_, err := WriteCompactCheckpoint(io.Discard, compactFixture(boot))
	require.Error(t, err)
	boot.Outputs = nil
	boot.Accounts = []Account{{Owner: Credential{}, Pending: 8}}
	_, err = WriteCompactCheckpoint(io.Discard, compactFixture(boot))
	require.Error(t, err)
	src := compactFixture(Bootstrap{Point: boot.Point})
	src.Basis.Active = 1
	_, err = WriteCompactCheckpoint(io.Discard, src)
	require.ErrorContains(t, err, "incomplete active stake")
	src.Basis.Active = 0
	src.Basis.Snapshot++
	_, err = WriteCompactCheckpoint(io.Discard, src)
	require.Error(t, err)
}

// BenchmarkCompactCheckpoint isolates the cost of a synthetic bootstrap
// and reward round. The link has just the crossing block. Measure mainnet
// block processing separately with BenchmarkConwayCarry.
func BenchmarkCompactCheckpoint(b *testing.B) {
	const pools, members = 2000, 500
	const accounts = pools * members
	const stake = 20_000_000_000
	src := compactFixture(
		Bootstrap{Point: Point{Target: 556, Slot: 154828799, Header: Hash{1}}},
	)
	basis := &src.Basis
	basis.Active = accounts * stake
	basis.Reserves = 7_000_000_000_000_000
	basis.Blocks = 10 * pools
	owner := func(i int) Credential { return Credential{Hash: fixtureID(1, i)} }
	indices := make(map[PoolID]int, pools)
	for i := range pools {
		id := fixtureID(0, i)
		indices[id] = i
		basis.Pools = append(basis.Pools, id)
		basis.Frozen = append(basis.Frozen, FrozenPool{
			ID: id, Account: owner(i), Margin: big.NewRat(1, 50),
			Stake: members * stake, Members: members, Produced: 10,
			OwnerStake: stake, Pledge: stake, Cost: 170_000_000,
		})
	}
	src.Accounts = func(emit func(Account) error) error {
		for i := range accounts {
			if err := emit(Account{Owner: owner(i), Pool: &basis.Pools[i%pools], Rewards: uint64(i)}); err != nil {
				return err
			}
		}
		return nil
	}
	src.Outputs = func(emit func(Output) error) error {
		for i := range 4 * accounts {
			tx := fixtureKey(2, i)
			order.PutUint32(tx[:4], uint32(i))
			if err := emit(Output{Tx: tx, Owner: owner(i % accounts), Coin: stake / 4}); err != nil {
				return err
			}
		}
		return nil
	}
	src.Members = func(id PoolID, emit func(Credential, uint64, bool) error) error {
		for j := range members {
			if err := emit(owner(indices[id]+j*pools), stake, j == 0); err != nil {
				return err
			}
		}
		return nil
	}
	file, err := os.CreateTemp(b.TempDir(), "state")
	require.NoError(b, err)
	defer file.Close()
	write := func(t testing.TB) Hash {
		t.Helper()
		rewind(t, file)
		digest, err := WriteCompactCheckpoint(file, src)
		require.NoError(t, err)
		return digest
	}
	b.Run("export", func(b *testing.B) {
		for b.Loop() {
			write(b)
		}
		size, err := file.Seek(0, io.SeekCurrent)
		require.NoError(b, err)
		b.ReportMetric(float64(size), "checkpoint-B")
	})
	b.Run("verify", func(b *testing.B) {
		digest := write(b)
		block := linkBlock(b, conway.EraConway, basis.At.Point)
		var blocks, link bytes.Buffer
		require.NoError(b, WriteBlock(&blocks, block.Cbor()))
		require.NoError(
			b,
			WriteCompactLink(
				b.Context(),
				&link,
				&blocks,
				basis.At,
				block.Hash(),
			),
		)
		for b.Loop() {
			d, err := VerifyCompact(
				b.Context(),
				file,
				digest,
				block.Hash(),
				bytes.NewReader(link.Bytes()),
			)
			require.NoError(b, err)
			require.Len(b, d.Entries, pools)
			require.Greater(
				b,
				d.Total,
				uint64(stake*accounts+accounts*(accounts-1)/2),
			)
		}
	})
}
