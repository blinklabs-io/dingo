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

package sqlstore

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// collapseKeyParam builds a row whose natural key is (epoch, key byte); the
// amount names which copy of the key the row is.
func collapseKeyParam(
	epoch int64,
	key byte,
	amount string,
) sqlitequery.SaveRewardAccountOutputParams {
	return sqlitequery.SaveRewardAccountOutputParams{
		Epoch:         epoch,
		CredentialTag: 0,
		StakingKey:    []byte{0x10, key},
		PoolKeyHash:   []byte{0x20, key},
		RewardType:    "member",
		Amount:        amount,
	}
}

// collapseOracle states the contract independently of the implementation:
// one row per natural key, carrying the last input row, in key order.
func collapseOracle(
	params []sqlitequery.SaveRewardAccountOutputParams,
) []sqlitequery.SaveRewardAccountOutputParams {
	last := map[string]sqlitequery.SaveRewardAccountOutputParams{}
	for _, p := range params {
		k := fmt.Sprintf(
			"%d/%d/%x/%x/%s",
			p.Epoch, p.CredentialTag, p.StakingKey, p.PoolKeyHash, p.RewardType,
		)
		last[k] = p
	}
	out := make([]sqlitequery.SaveRewardAccountOutputParams, 0, len(last))
	for _, p := range last {
		out = append(out, p)
	}
	slices.SortFunc(out, compareRewardAccountOutputParams)
	return out
}

func TestSortRewardAccountOutputParamsLastRowWins(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   []sqlitequery.SaveRewardAccountOutputParams
		want []string // amounts in output order
	}{
		{"no duplicates", []sqlitequery.SaveRewardAccountOutputParams{
			collapseKeyParam(1, 3, "a"),
			collapseKeyParam(1, 1, "b"),
			collapseKeyParam(1, 2, "c"),
		}, []string{"b", "c", "a"}},
		{"adjacent duplicate", []sqlitequery.SaveRewardAccountOutputParams{
			collapseKeyParam(1, 1, "first"),
			collapseKeyParam(1, 1, "last"),
			collapseKeyParam(1, 2, "other"),
		}, []string{"last", "other"}},
		{"non-adjacent duplicate", []sqlitequery.SaveRewardAccountOutputParams{
			collapseKeyParam(1, 1, "first"),
			collapseKeyParam(1, 2, "mid"),
			collapseKeyParam(1, 3, "mid2"),
			collapseKeyParam(1, 1, "last"),
		}, []string{"last", "mid", "mid2"}},
		{"three copies", []sqlitequery.SaveRewardAccountOutputParams{
			collapseKeyParam(1, 1, "one"),
			collapseKeyParam(1, 2, "x"),
			collapseKeyParam(1, 1, "two"),
			collapseKeyParam(1, 3, "y"),
			collapseKeyParam(1, 1, "three"),
		}, []string{"three", "x", "y"}},
		{"same key different epoch is distinct", []sqlitequery.SaveRewardAccountOutputParams{
			collapseKeyParam(2, 1, "e2"),
			collapseKeyParam(1, 1, "e1"),
		}, []string{"e1", "e2"}},
		{"only duplicates", []sqlitequery.SaveRewardAccountOutputParams{
			collapseKeyParam(1, 1, "a"),
			collapseKeyParam(1, 1, "b"),
			collapseKeyParam(1, 1, "c"),
			collapseKeyParam(1, 1, "d"),
		}, []string{"d"}},
		{"single", []sqlitequery.SaveRewardAccountOutputParams{
			collapseKeyParam(1, 1, "a"),
		}, []string{"a"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := sortRewardAccountOutputParams(slices.Clone(tc.in))
			amounts := make([]string, len(got))
			for i, p := range got {
				amounts[i] = p.Amount
			}
			require.Equal(t, tc.want, amounts)
			// Idempotent: a collapsed batch is unchanged by a second pass.
			again := sortRewardAccountOutputParams(slices.Clone(got))
			require.Equal(t, got, again)
		})
	}
}

func TestSortRewardAccountOutputParamsMatchesOracle(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(8319))
	for round := range 50 {
		n := 1 + rng.Intn(400)
		in := make([]sqlitequery.SaveRewardAccountOutputParams, n)
		for i := range in {
			// A small key space forces many duplicates.
			in[i] = collapseKeyParam(
				int64(rng.Intn(4)),
				byte(rng.Intn(25)),
				fmt.Sprintf("r%d-%d", round, i),
			)
			in[i].CredentialTag = int64(rng.Intn(2))
		}
		got := sortRewardAccountOutputParams(slices.Clone(in))
		require.Equal(t, collapseOracle(in), got, "round %d", round)
	}
}

func TestSaveRewardAccountOutputsLastRowWinsAcrossChunks(t *testing.T) {
	t.Parallel()
	store := newMigratedTestStore(t)
	// More rows than one insert chunk, with the first and last key of the
	// batch each repeated at the far end and in the middle.
	const total = 2300
	outputs := make([]*models.RewardAccountOutput, 0, total+3)
	for i := range total {
		outputs = append(outputs, &models.RewardAccountOutput{
			Epoch:       7,
			StakingKey:  []byte{0x30, byte(i >> 8), byte(i)},
			PoolKeyHash: []byte{0x40},
			RewardType:  "member",
			Amount:      types.Uint64(1),
		})
	}
	dup := func(i int, amount uint64) *models.RewardAccountOutput {
		o := *outputs[i]
		o.Amount = types.Uint64(amount)
		return &o
	}
	outputs = append(outputs,
		dup(0, 2),
		dup(total/2, 3),
		dup(total-1, 4),
		dup(0, 5),
	)
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))

	var rows int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM reward_account_output`,
	).Scan(&rows))
	require.Equal(t, total, rows)
	amount := func(i int) string {
		var a string
		require.NoError(t, store.writeDB.QueryRow(
			`SELECT amount FROM reward_account_output WHERE staking_key = ?`,
			outputs[i].StakingKey,
		).Scan(&a))
		return a
	}
	require.Equal(t, "5", amount(0))
	require.Equal(t, "3", amount(total/2))
	require.Equal(t, "4", amount(total-1))
	require.Equal(t, "1", amount(1))
}

func TestSortRewardAccountOutputParamsAllocations(t *testing.T) {
	// Not t.Parallel: testing.AllocsPerRun measures process-wide allocations.
	const batch = 2048
	const runs = 20
	mk := func() []sqlitequery.SaveRewardAccountOutputParams {
		in := make([]sqlitequery.SaveRewardAccountOutputParams, batch)
		for i := range in {
			in[i] = collapseKeyParam(int64(i%7), byte(i%251), "x")
		}
		return in
	}
	// Inputs are built outside the measured function; AllocsPerRun makes one
	// warm-up call plus runs calls.
	inputs := make([][]sqlitequery.SaveRewardAccountOutputParams, runs+1)
	for i := range inputs {
		inputs[i] = mk()
	}
	next := 0
	allocs := testing.AllocsPerRun(runs, func() {
		_ = sortRewardAccountOutputParams(inputs[next])
		next++
	})
	// Sorting then collapsing adjacent rows needs no batch-sized map or key
	// strings.
	require.Zero(t, allocs, "allocations per batch")
}
