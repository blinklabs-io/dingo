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
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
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

	var d stakeproof.Distribution
	require.NoError(t, json.Unmarshal([]byte(got), &d))
	root := d.Root.String()
	require.Equal(t, got, runCLI("distribution", root, writeJSON("mark", d)))
	p, err := d.Prove(pool)
	require.NoError(t, err)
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
