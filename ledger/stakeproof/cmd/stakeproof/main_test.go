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

package main

import (
	"bytes"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func TestOfflineVerification(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeJSON := func(name string, value any) string {
		path := filepath.Join(dir, name)
		raw, err := json.Marshal(value)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, raw, 0o600))
		return path
	}
	runCLI := func(args ...string) string {
		t.Helper()
		var out bytes.Buffer
		require.NoError(t, run(args, &out))
		return out.String()
	}
	pool := stakeproof.PoolID{1}
	boot := stakeproof.Bootstrap{
		Point: stakeproof.Point{
			Target: 556, Slot: 154828799, Header: stakeproof.Hash{2},
		},
		Pools: []stakeproof.PoolID{pool},
	}
	state := writeJSON("state", boot)
	checkpoint, err := boot.Checkpoint()
	require.NoError(t, err)
	require.Equal(t, checkpoint.String()+"\n", runCLI("checkpoint", state))

	block, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithBlockNumber(2).
		WithSlot(154828800).
		WithPreviousHash(boot.Header).
		Build()
	require.NoError(t, err)
	src := filepath.Join(dir, "blocks")
	f, err := os.Create(src)
	require.NoError(t, err)
	require.NoError(t, stakeproof.WriteBlock(f, block.Cbor()))
	require.NoError(t, f.Close())

	end := block.Hash().String()
	path := filepath.Join(dir, "proof")
	generated := runCLI("prove", state, src, end, path)
	var output bytes.Buffer
	require.Error(t, run([]string{"prove", state, src, end, path}, &output))
	require.Error(t, run([]string{"verify", end, end, path}, &output))
	require.Empty(t, output.Bytes())
	got := runCLI("verify", checkpoint.String(), end, path)
	require.Equal(t, generated, got)

	headers := filepath.Join(dir, "headers.zst")
	packed := filepath.Join(dir, "packed.zst")
	require.Equal(
		t,
		got,
		runCLI(
			"prove",
			"--reuse",
			checkpoint.String(),
			"--zstd",
			"--headers",
			headers,
			state,
			src,
			end,
			packed,
		),
	)
	require.Equal(
		t,
		got,
		runCLI(
			"verify",
			"--headers",
			headers,
			checkpoint.String(),
			end,
			packed,
		),
	)
	// A hit cannot require archived source files. It must still authenticate both anchors.
	reuse := []string{
		"prove",
		"--reuse",
		checkpoint.String(),
		"--headers",
		headers,
		"missing",
		"missing",
		end,
		packed,
	}
	require.Equal(t, got, runCLI(reuse...))
	reuse[2] = end
	require.Error(t, run(reuse, &output))
	reuse[2] = checkpoint.String()
	reuse[7] = checkpoint.String()
	require.Error(t, run(reuse, &output))
	reuse[7] = end
	raw, err := os.ReadFile(packed)
	require.NoError(t, err)
	raw[len(raw)-1] ^= 1
	require.NoError(t, os.WriteFile(packed, raw, 0o600))
	require.Error(t, run(reuse, &output))
	fail := filepath.Join(dir, "no-proof")
	require.Error(
		t,
		run([]string{"prove", "--reuse", end, state, src, end, fail}, &output),
	)
	require.NoFileExists(t, fail)
	require.Error(
		t,
		run(
			[]string{"prove", "--headers", headers, state, src, end, fail},
			&output,
		),
	)
	require.NoFileExists(t, fail)
	require.Empty(t, output.Bytes())

	var d stakeproof.Distribution
	require.NoError(t, json.Unmarshal([]byte(got), &d))
	root := d.Root.String()
	require.Equal(t, got, runCLI("distribution", root, writeJSON("mark", d)))
	p, err := d.Prove(pool)
	require.NoError(t, err)
	var opened stakeproof.Proof
	encoded := runCLI(
		"opening",
		root,
		pool.String(),
		filepath.Join(dir, "mark"),
	)
	require.NoError(t, json.Unmarshal([]byte(encoded), &opened))
	require.Equal(t, p, opened)
	require.Error(
		t,
		run(
			[]string{"opening", end, pool.String(), filepath.Join(dir, "mark")},
			&output,
		),
	)
	opening := writeJSON("opening", p)
	var e stakeproof.Entry
	entry := runCLI("member", root, pool.String(), opening)
	require.NoError(t, json.Unmarshal([]byte(entry), &e))
	require.Equal(t, stakeproof.Entry{Pool: pool}, e)
	wrong := stakeproof.PoolID{9}
	require.Error(
		t,
		run([]string{"member", root, wrong.String(), opening}, &output),
	)
}

func TestReadProver(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	name := filepath.Join(dir, "projection")
	b := stakeproof.Bootstrap{
		Point: stakeproof.Point{
			Target: 556,
			Slot:   154828799,
			Header: stakeproof.Hash{2},
		},
		Pools: []stakeproof.PoolID{{1}},
	}
	b.Outputs = []stakeproof.Output{{Tx: stakeproof.Hash{3}, Coin: 5}}
	b.Accounts = []stakeproof.Account{{Pool: &b.Pools[0], Pending: 7}}
	raw, err := json.Marshal(b)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(name, raw, 0o600))
	got, err := readProver(name)
	require.NoError(t, err)
	want, err := b.Checkpoint()
	require.NoError(t, err)
	require.Equal(t, want, got.Checkpoint())
	for _, bad := range []string{"[]", string(raw) + "{}", string(raw[:len(raw)-1]), `{"unknown":[]}`, `{"accounts":{}}`, `{"outputs":[],"outputs":[]}`, `{"accounts":[{"extra":5}]}`} {
		require.NoError(t, os.WriteFile(name, []byte(bad), 0o600))
		_, err = readProver(name)
		require.Error(t, err)
	}
}

func TestOfflineLinks(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	start := stakeproof.Point{
		Target: 209,
		Slot:   4492799,
		Header: stakeproof.Hash{1},
	}
	point := filepath.Join(dir, "point")
	raw, err := json.Marshal(start)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(point, raw, 0o600))
	block, err := fixtures.NewBlockBuilder(shelley.EraShelley).
		WithPreviousHash(start.Header).
		WithBlockNumber(1).
		WithSlot(4924800).
		Build()
	require.NoError(t, err)
	var src, out bytes.Buffer
	require.NoError(t, stakeproof.WriteBlock(&src, block.Cbor()))
	input, artifact := filepath.Join(dir, "source"), filepath.Join(dir, "link")
	require.NoError(t, os.WriteFile(input, src.Bytes(), 0o600))
	startHash, end := start.Header.String(), block.Hash().String()
	require.Error(
		t,
		run([]string{"link", point, input, startHash, artifact}, &out),
	)
	require.NoFileExists(t, artifact)
	args := []string{"link", point, input, end, artifact}
	require.NoError(t, run(args, &out))
	require.Error(t, run(args, &out))
	require.Error(
		t,
		run([]string{"follow", startHash, startHash, artifact}, &out),
	)
	require.Empty(t, out.Bytes())
	require.NoError(t, run([]string{"follow", startHash, end, artifact}, &out))
	var d []stakeproof.Distribution
	require.NoError(t, json.Unmarshal(out.Bytes(), &d))
	require.Len(t, d, 1)
	require.Equal(t, uint64(209), d[0].Epoch)
	require.NoError(t, d[0].Verify(d[0].Root))
}

func TestCompactCommands(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	file := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		return path
	}
	point := stakeproof.CompactPoint{
		Point: stakeproof.Point{
			Target: 556,
			Slot:   154828799,
			Header: stakeproof.Hash{3},
		},
		Start: 154396800, Length: 432000, Network: 764824073,
	}
	key := stakeproof.Credential{Hash: stakeproof.PoolID{2}}
	pool := stakeproof.PoolID{1}
	src := stakeproof.CompactSource{
		Basis: stakeproof.CompactBasis{
			At: point, Window: 172800, Snapshot: 553, Pools: []stakeproof.PoolID{pool},

			MonetaryExpansion: big.NewRat(0, 1),
			TreasuryExpansion: big.NewRat(0, 1),
			Decentralization:  big.NewRat(0, 1),
			PledgeInfluence:   big.NewRat(0, 1),
			ActiveSlotsCoeff:  big.NewRat(1, 20),
			OptimalPoolCount:  500, ProtocolMajorVersion: 10,
			MaxLovelaceSupply: 45_000_000_000_000_000,
		},
		Accounts: func(emit func(stakeproof.Account) error) error {
			return emit(stakeproof.Account{Owner: key, Pool: &pool, Rewards: 9})
		},
		Outputs: func(emit func(stakeproof.Output) error) error {
			return emit(
				stakeproof.Output{Tx: stakeproof.Hash{4}, Coin: 15, Owner: key},
			)
		},
		Members: func(stakeproof.PoolID, func(stakeproof.Credential, uint64, bool) error) error { return nil },
	}
	var state, blocks, out bytes.Buffer
	digest, err := stakeproof.WriteCompactCheckpoint(&state, src)
	require.NoError(t, err)
	receipt, err := json.Marshal(
		stakeproof.CompactReceipt{CompactPoint: point, Digest: digest},
	)
	require.NoError(t, err)
	b, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithSlot(154828800).
		WithPreviousHash(point.Header).
		WithBlockNumber(2).
		Build()
	require.NoError(t, err)
	require.NoError(t, stakeproof.WriteBlock(&blocks, b.Cbor()))
	link := filepath.Join(dir, "link")
	pack := []string{
		"compact-link",
		file("point", receipt),
		file("blocks", blocks.Bytes()),
		b.Hash().String(),
		link,
	}
	require.NoError(t, run(pack, &out))
	require.Error(t, run(pack, &out))
	args := []string{
		"compact-verify",
		digest.String(),
		file("state", state.Bytes()),
		b.Hash().String(),
		link,
	}
	require.NoError(t, run(args, &out))
	var d stakeproof.Distribution
	require.NoError(t, json.Unmarshal(out.Bytes(), &d))
	require.Equal(t, uint64(24), d.Total)
	require.NoError(t, d.Verify(d.Root))
	args[1] = b.Hash().String()
	out.Reset()
	require.Error(t, run(args, &out))
	require.Empty(t, out.Bytes())
}

func TestCompactFollow(t *testing.T) {
	t.Parallel()
	const dir = "../../testdata/continuous/"
	next := filepath.Join(t.TempDir(), "next.zst")
	args := []string{
		"compact-follow", dir + "config.json",
		"ade01acfd37a759479ce1465846b6d56f3aec00eb82f7f59f628460ac201b656",
		dir + "start.zst",
		"b17a63e088164eafc75961feb4cd702215f6445e1ed42e185930b146500637af",
		next, "../../testdata/devnet-3/link.zst", dir + "to-4.zst",
	}
	var out bytes.Buffer
	require.Error(t, run(args[:7], &out))
	require.NoFileExists(t, next)
	require.Empty(t, out.Bytes())
	require.NoError(t, run(args, &out))
	var result struct {
		Distributions []stakeproof.Distribution
		Next          stakeproof.CompactReceipt
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &result))
	require.Len(t, result.Distributions, 2)
	require.Equal(t, uint64(5), result.Next.Target)
	require.Equal(t, args[4], result.Next.Header.String())
	require.FileExists(t, next)
	require.Error(t, run(args, &out))
}
