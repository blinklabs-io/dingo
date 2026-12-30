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
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

type deltaCred struct {
	tag  uint8
	key  []byte
	pool int
}

func deltaCredKey(i int) []byte {
	return bytes.Repeat([]byte{byte(i >> 24), byte(i >> 16), byte(i >> 8), byte(i)}, 7)
}

func deltaPoolKey(i int) []byte { return bytes.Repeat([]byte{0xa0 + byte(i)}, 28) }

// deltaWorld is the evolving stake distribution the scenario captures.
type deltaWorld struct {
	rng    *rand.Rand
	stakes map[int]*models.RewardStakeInput
	next   int
}

func (w *deltaWorld) row(i int) *models.RewardStakeInput {
	return &models.RewardStakeInput{
		PoolKeyHash:   deltaPoolKey(i % 4),
		StakingKey:    deltaCredKey(i),
		CredentialTag: uint8(i % 2),
		Stake:         types.Uint64(uint64(1000 + i)),
		Registered:    true,
		Owner:         i%11 == 0,
	}
}

// mutate applies assorted changes: stake movement, delegation moves,
// deregistration, pool retirement, owner flips, removals and additions.
func (w *deltaWorld) mutate(epoch uint64) {
	keys := make([]int, 0, len(w.stakes))
	for k := range w.stakes {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		r := w.rng.Intn(100)
		in := w.stakes[k]
		switch {
		case r < 5:
			in.Stake += types.Uint64(w.rng.Intn(50) + 1)
		case r < 7:
			in.PoolKeyHash = deltaPoolKey(w.rng.Intn(4))
		case r < 8:
			in.Registered = !in.Registered
		case r < 9:
			in.Owner = !in.Owner
		case r < 10:
			delete(w.stakes, k)
		}
	}
	if epoch%4 == 0 {
		for k, in := range w.stakes {
			if bytes.Equal(in.PoolKeyHash, deltaPoolKey(3)) {
				delete(w.stakes, k)
			}
		}
	}
	for range 3 {
		w.stakes[w.next] = w.row(w.next)
		w.next++
	}
}

func (w *deltaWorld) capture(epoch uint64) []*models.RewardStakeInput {
	ret := make([]*models.RewardStakeInput, 0, len(w.stakes))
	for _, in := range w.stakes {
		c := *in
		c.Epoch = epoch
		c.CapturedSlot = epoch * 100
		c.BoundarySlot = epoch*100 + 10
		c.PoolKeyHash = bytes.Clone(in.PoolKeyHash)
		ret = append(ret, &c)
	}
	slices.SortFunc(ret, func(a, b *models.RewardStakeInput) int {
		if c := bytes.Compare(a.PoolKeyHash, b.PoolKeyHash); c != 0 {
			return c
		}
		if a.CredentialTag != b.CredentialTag {
			return int(a.CredentialTag) - int(b.CredentialTag)
		}
		return bytes.Compare(a.StakingKey, b.StakingKey)
	})
	return ret
}

func stripIDs(rows []*models.RewardStakeInput) []models.RewardStakeInput {
	out := make([]models.RewardStakeInput, len(rows))
	for i, r := range rows {
		out[i] = *r
		out[i].ID = 0
	}
	return out
}

// requireSameStakeInputReaders compares every reader of the stake inputs of
// the epochs in [from, to] between the full-row store and the delta store.
func requireSameStakeInputReaders(
	t *testing.T, full, delta *Store, from, to uint64, creds int,
) {
	t.Helper()
	for e := from; e <= to; e++ {
		msg := fmt.Sprintf("epoch %d", e)
		a, err := full.GetRewardStakeInputs(e, nil)
		require.NoError(t, err)
		b, err := delta.GetRewardStakeInputs(e, nil)
		require.NoError(t, err)
		require.Equal(t, stripIDs(a), stripIDs(b), msg)
		lo, hi := deltaPoolKey(1), deltaPoolKey(2)
		a, err = full.GetRewardStakeInputsInPoolKeyHashRange(e, lo, hi, nil)
		require.NoError(t, err)
		b, err = delta.GetRewardStakeInputsInPoolKeyHashRange(e, lo, hi, nil)
		require.NoError(t, err)
		require.Equal(t, stripIDs(a), stripIDs(b), msg)
		for _, pool := range [][]byte{nil, deltaPoolKey(0), deltaPoolKey(2)} {
			for _, page := range [][2]int{{0, 0}, {7, 0}, {5, 9}, {3, 1000}} {
				ra, ta, err := full.GetEpochStakes(e, pool, page[0], page[1], nil)
				require.NoError(t, err)
				rb, tb, err := delta.GetEpochStakes(e, pool, page[0], page[1], nil)
				require.NoError(t, err)
				require.Equal(t, ta, tb, msg)
				require.Equal(t, ra, rb, msg)
				if pool == nil {
					continue
				}
				for _, s := range []*Store{full, delta} {
					starts, err := s.GetEpochStakeSliceStarts(e, nil)
					require.NoError(t, err)
					rc, tc, err := s.GetPoolEpochStakesInSlices(
						e, pool, starts, page[0], page[1], nil,
					)
					require.NoError(t, err)
					require.Equal(t, ta, tc, msg)
					require.Equal(t, ra, rc, msg)
				}
			}
		}
	}
	for i := 0; i < creds; i += 3 {
		for _, order := range []string{"asc", "desc"} {
			ra, ta, err := full.GetAccountStakeHistory(
				uint8(i%2), deltaCredKey(i), to+1, 4, 1, order, nil,
			)
			require.NoError(t, err)
			rb, tb, err := delta.GetAccountStakeHistory(
				uint8(i%2), deltaCredKey(i), to+1, 4, 1, order, nil,
			)
			require.NoError(t, err)
			require.Equal(t, ta, tb, i)
			require.Equal(t, ra, rb, i)
		}
	}
	ea, oka, err := full.GetEarliestRewardStakeInputEpoch(nil)
	require.NoError(t, err)
	eb, okb, err := delta.GetEarliestRewardStakeInputEpoch(nil)
	require.NoError(t, err)
	require.Equal(t, oka, okb)
	require.Equal(t, ea, eb)
}

func countDeltaTableRows(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
	return n
}

// TestRewardStakeInputSetMatchesFullRows captures many consecutive epochs both
// as full rows and as delta sets and requires every reader to return the same
// values for every epoch, across a rollback and a prune.
func TestRewardStakeInputSetMatchesFullRows(t *testing.T) {
	t.Parallel()
	full := newManagementTestStore(t)
	delta, deltaDB := newManagementTestStoreWithRawDB(t)
	runStakeInputSetScenario(t, full, delta)
	require.Less(t, countDeltaTableRows(t, deltaDB, "reward_stake_input_span"), 60+11*30)
}

// runStakeInputSetScenario captures epochs into full and as delta sets into
// delta and compares every reader, across a rollback, a prune and a full-row
// amendment.
func runStakeInputSetScenario(t *testing.T, full, delta *Store) {
	t.Helper()
	w := &deltaWorld{
		rng: rand.New(rand.NewSource(7)), stakes: map[int]*models.RewardStakeInput{},
	}
	for range 60 {
		w.stakes[w.next] = w.row(w.next)
		w.next++
	}
	capture := func(e uint64) {
		in := w.capture(e)
		a := slices.Clone(in)
		require.NoError(t, full.DeleteRewardInputsForEpoch(e, nil))
		require.NoError(t, full.SaveRewardStakeInputs(a, nil))
		b := slices.Clone(in)
		require.NoError(t, delta.DeleteRewardInputsForEpoch(e, nil))
		require.NoError(t, delta.SaveRewardStakeInputSet(e, b, nil))
	}
	for e := uint64(1); e <= 12; e++ {
		w.mutate(e)
		capture(e)
	}
	requireSameStakeInputReaders(t, full, delta, 1, 12, w.next)

	// Roll back past epochs 10 through 12, then capture different epochs.
	for _, s := range []*Store{full, delta} {
		require.NoError(t, s.DeleteRewardStateAfterSlot(9*100+50, nil))
	}
	requireSameStakeInputReaders(t, full, delta, 1, 12, w.next)
	w.stakes = map[int]*models.RewardStakeInput{}
	w.next = 0
	for range 40 {
		w.stakes[w.next] = w.row(w.next)
		w.next++
	}
	for e := uint64(10); e <= 15; e++ {
		w.mutate(e)
		capture(e)
	}
	requireSameStakeInputReaders(t, full, delta, 1, 15, w.next)

	// Re-capturing the newest epoch replaces it.
	w.mutate(15)
	capture(15)
	requireSameStakeInputReaders(t, full, delta, 1, 15, w.next)

	for _, s := range []*Store{full, delta} {
		require.NoError(t, s.DeleteRewardStateBeforeEpoch(t.Context(), 11, nil))
	}
	requireSameStakeInputReaders(t, full, delta, 1, 15, w.next)

	// A full-row amendment of a delta epoch lands on the same set.
	amend, err := full.GetRewardStakeInputs(13, nil)
	require.NoError(t, err)
	amend = amend[:3]
	for _, in := range amend {
		in.Stake++
	}
	require.NoError(t, full.SaveRewardStakeInputs(slices.Clone(amend), nil))
	require.NoError(t, delta.SaveRewardStakeInputs(slices.Clone(amend), nil))
	requireSameStakeInputReaders(t, full, delta, 1, 15, w.next)
	w.mutate(16)
	capture(16)
	requireSameStakeInputReaders(t, full, delta, 1, 16, w.next)

	// A full-row amendment of the newest epoch breaks the chain: the next
	// delta capture cannot reuse the preceding set and writes its own.
	amend, err = full.GetRewardStakeInputs(16, nil)
	require.NoError(t, err)
	amend = amend[:2]
	for _, in := range amend {
		in.Stake += 5
	}
	require.NoError(t, full.SaveRewardStakeInputs(slices.Clone(amend), nil))
	require.NoError(t, delta.SaveRewardStakeInputs(slices.Clone(amend), nil))
	w.mutate(17)
	capture(17)
	requireSameStakeInputReaders(t, full, delta, 1, 17, w.next)
}

// BenchmarkRewardStakeInputCapture measures one epoch-boundary capture of a
// stake distribution in which 1% of the credentials changed, saved as full
// rows and as a delta set. rows/op is the rows the capture inserted.
func BenchmarkRewardStakeInputCapture(b *testing.B) {
	for _, size := range []int{10_000, 100_000} {
		for _, mode := range []string{"full", "delta"} {
			b.Run(fmt.Sprintf("%s/%d", mode, size), func(b *testing.B) {
				b.StopTimer()
				store := newBenchmarkStore(b)
				set := make([]*models.RewardStakeInput, size)
				for i := range set {
					set[i] = &models.RewardStakeInput{
						PoolKeyHash:   deltaPoolKey(i % 4),
						StakingKey:    deltaCredKey(i),
						CredentialTag: 0,
						Stake:         types.Uint64(uint64(1000 + i)),
						Registered:    true,
					}
				}
				slices.SortFunc(set, func(a, c *models.RewardStakeInput) int {
					if r := bytes.Compare(a.PoolKeyHash, c.PoolKeyHash); r != 0 {
						return r
					}
					return bytes.Compare(a.StakingKey, c.StakingKey)
				})
				save := func(epoch uint64) {
					rows := make([]*models.RewardStakeInput, len(set))
					for i, in := range set {
						c := *in
						c.Epoch, c.CapturedSlot, c.BoundarySlot = epoch, epoch*100, epoch*100+1
						rows[i] = &c
					}
					if err := store.DeleteRewardInputsForEpoch(epoch, nil); err != nil {
						b.Fatal(err)
					}
					var err error
					if mode == "full" {
						err = store.SaveRewardStakeInputs(rows, nil)
					} else {
						err = store.SaveRewardStakeInputSet(epoch, rows, nil)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				save(1)
				b.StartTimer()
				for n := 0; n < b.N; n++ {
					b.StopTimer()
					for i := 0; i < size/100; i++ {
						set[(n*size/100+i*97)%size].Stake++
					}
					b.StartTimer()
					save(uint64(n) + 2)
				}
				b.ReportMetric(float64(size), "inputs/op")
				if mode == "delta" {
					b.ReportMetric(float64(size/100), "rows/op")
				} else {
					b.ReportMetric(float64(size), "rows/op")
				}
			})
		}
	}
}

func newBenchmarkStore(b *testing.B) *Store {
	b.Helper()
	db, err := sql.Open(
		"sqlite",
		fmt.Sprintf(
			"file:sqlstore_%d?mode=memory&cache=shared",
			testStoreSequence.Add(1),
		),
	)
	require.NoError(b, err)
	seedMigratedSQLite(b, db)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(b, err)
	store, err := New(Config{
		WriteDB:         db,
		Dialect:         SQLiteDialect(),
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
	})
	require.NoError(b, err)
	require.NoError(b, store.Start(context.Background()))
	b.Cleanup(func() { require.NoError(b, store.Close()) })
	return store
}

func BenchmarkRewardStakeInputPoolRange(b *testing.B) {
	store := newBenchmarkStore(b)
	// A snapshot mark counts every delegator, even when reading one pool.
	const total = 100_000
	rows := make([]*models.RewardStakeInput, total)
	for i := range rows {
		rows[i] = &models.RewardStakeInput{
			Epoch:       414,
			StakingKey:  deltaCredKey(i),
			PoolKeyHash: deltaPoolKey(i % 100),
			Stake:       1000,
			Registered:  true,
		}
	}
	require.NoError(b, store.SaveRewardStakeInputSet(414, rows, nil))
	poolKey := deltaPoolKey(1)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		got, err := store.GetRewardStakeInputsInPoolKeyHashRange(
			414,
			poolKey,
			poolKey,
			nil,
		)
		require.NoError(b, err)
		require.Len(b, got, total/100)
	}
}

func BenchmarkRewardStakeInputFullDeltaRead(b *testing.B) {
	store := newBenchmarkStore(b)
	const total = 100_000
	rows := make([]*models.RewardStakeInput, total)
	for i := range rows {
		rows[i] = &models.RewardStakeInput{
			Epoch:       414,
			StakingKey:  deltaCredKey(i),
			PoolKeyHash: deltaPoolKey(i % 100),
			Stake:       1000,
			Registered:  true,
		}
	}
	require.NoError(b, store.SaveRewardStakeInputSet(414, rows, nil))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		got, err := store.GetRewardStakeInputs(414, nil)
		require.NoError(b, err)
		require.Len(b, got, total)
	}
}
