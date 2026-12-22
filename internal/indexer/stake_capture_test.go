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

package indexer

import (
	"bytes"
	"context"
	"math/big"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/require"
)

const captureEpochLength = 1000

type captureSeed struct {
	pool []byte
}

func captureCred(i int) []byte {
	return bytes.Repeat([]byte{0xa0 + byte(i)}, 28)
}

// seedCaptureDB registers one pool and six delegators with stake in db, and
// the epochs the boundaries below land in.
func seedCaptureDB(t *testing.T, db *database.Database) captureSeed {
	t.Helper()
	ctx := context.Background()
	for epoch := range uint64(8) {
		require.NoError(t, db.SetEpoch(
			epoch*captureEpochLength, epoch, nil, nil, nil, nil,
			eras.ConwayEraDesc.Id, 1, captureEpochLength, nil,
		))
	}
	pool := bytes.Repeat([]byte{0x70}, 28)
	reg := &models.PoolRegistration{
		PoolKeyHash: pool, AddedSlot: 10, Pledge: 1, Cost: 340000000,
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		VrfKeyHash:    make([]byte, 32),
		RewardAccount: bytes.Repeat([]byte{0xee}, 28),
	}
	require.NoError(t, db.ImportPool(ctx, nil, &models.Pool{
		PoolKeyHash: pool, VrfKeyHash: make([]byte, 32), Pledge: 1,
		Cost: 340000000, Margin: reg.Margin, RewardAccount: reg.RewardAccount,
	}, reg))
	for i := range 6 {
		require.NoError(t, db.CreateAccount(ctx, nil, &models.Account{
			StakingKey: captureCred(i), AddedSlot: 20, Active: true,
			Pool: pool,
		}))
		addCaptureUtxo(t, db, i, 30, 1_000_000*uint64(i+1))
	}
	return captureSeed{pool: pool}
}

func addCaptureUtxo(
	t *testing.T,
	db *database.Database,
	i int,
	slot uint64,
	amount uint64,
) types.UtxoKey {
	t.Helper()
	txID := bytes.Repeat([]byte{byte(i + 1)}, 32)
	txID[0], txID[1] = byte(slot), byte(slot>>8)
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId: txID, OutputIdx: uint32(i), StakingKey: captureCred(i),
		Address: []byte("addr_test1capture"),
		Amount:  types.Uint64(amount), AddedSlot: slot,
	}))
	return types.UtxoKey{TxId: txID, OutputIdx: uint32(i)}
}

// captureBoundary runs the SNAP read and the persist of epoch's mark
// snapshot in one transaction, as the epoch rollover does.
func captureBoundary(
	t *testing.T,
	db *database.Database,
	mgr *snapshot.Manager,
	epoch uint64,
) {
	t.Helper()
	slot := epoch * captureEpochLength
	evt := event.EpochTransitionEvent{
		PreviousEpoch: epoch - 1, NewEpoch: epoch, BoundarySlot: slot,
		EpochNonce: []byte{0x01, 0x02}, ProtocolVersion: 9,
		SnapshotSlot: slot - 1,
	}
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, mgr.ComputeEpochBoundarySnapshot(
		context.Background(), txn, evt,
	))
	require.NoError(t, mgr.CaptureEpochBoundarySnapshot(
		context.Background(), txn, evt,
	))
	require.NoError(t, txn.Commit())
}

// runCaptureScenario captures epochs 2 through 5 over db with mgr, changing
// the stake of some delegators between boundaries.
func runCaptureScenario(
	t *testing.T,
	db *database.Database,
	mgr *snapshot.Manager,
) {
	t.Helper()
	seedCaptureDB(t, db)
	captureBoundary(t, db, mgr, 2)
	addCaptureUtxo(t, db, 1, 1_100, 500_000)
	addCaptureUtxo(t, db, 4, 1_100, 250_000)
	captureBoundary(t, db, mgr, 3)
	captureBoundary(t, db, mgr, 4)
	addCaptureUtxo(t, db, 0, 3_100, 7_000_000)
	captureBoundary(t, db, mgr, 5)
}

type storedStakeInput struct {
	pool  string
	tag   uint8
	key   string
	stake uint64
}

func readStakeInputs(
	t *testing.T,
	db *database.Database,
	epoch uint64,
) []storedStakeInput {
	t.Helper()
	rows, err := db.Metadata().GetRewardStakeInputs(epoch, nil)
	require.NoError(t, err)
	out := make([]storedStakeInput, 0, len(rows))
	for _, row := range rows {
		require.True(t, row.Registered)
		out = append(out, storedStakeInput{
			pool: string(row.PoolKeyHash), tag: row.CredentialTag,
			key: string(row.StakingKey), stake: uint64(row.Stake),
		})
	}
	slices.SortFunc(out, func(a, b storedStakeInput) int {
		if a.tag != b.tag {
			return int(a.tag) - int(b.tag)
		}
		return bytes.Compare([]byte(a.key), []byte(b.key))
	})
	return out
}

func stakeSetIsDelta(
	t *testing.T,
	db *database.Database,
	epoch uint64,
) bool {
	t.Helper()
	store, ok := db.Metadata().(metadata.HistoryStore)
	require.True(t, ok)
	set, found, err := store.GetEpochStakeSet(epoch, nil)
	require.NoError(t, err)
	require.True(t, found, "epoch %d stores no stake rows", epoch)
	return set.Delta
}

// While the deferred-index cycle is open the IndexerDB stores each epoch's
// stake inputs as full rows, not as spans, and every reader returns the
// distribution the span storage returns.
func TestIndexerCapturesStakeInputsAsFullRowsWhileCycleOpen(t *testing.T) {
	t.Parallel()
	indexer, indexerDB := newRewardDeriver(t)
	indexer.fullRowStakeInputs.Store(true)
	runCaptureScenario(t, indexerDB, indexer.snap)

	// The node's own storage of the same history, as the baseline.
	plain, err := dbtest.NewReleasedDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	runCaptureScenario(t, plain, snapshot.NewManager(
		dbadapter.New(plain), nil, nil,
	))

	require.True(t, stakeSetIsDelta(t, plain, 5),
		"the baseline no longer stores spans, so the comparison proves nothing")
	for epoch := uint64(2); epoch <= 5; epoch++ {
		require.Falsef(t, stakeSetIsDelta(t, indexerDB, epoch),
			"epoch %d was captured as a delta set", epoch)
		got := readStakeInputs(t, indexerDB, epoch)
		require.Len(t, got, 6, "epoch %d", epoch)
		require.Equalf(t, readStakeInputs(t, plain, epoch), got,
			"epoch %d differs from the span storage", epoch)
	}
	// The scenario's stake changes reach the stored rows.
	byKey := map[string]uint64{}
	for _, row := range readStakeInputs(t, indexerDB, 5) {
		byKey[row.key] = row.stake
	}
	require.Equal(t, uint64(8_000_000), byKey[string(captureCred(0))])
	require.Equal(t, uint64(2_500_000), byKey[string(captureCred(1))])
	require.Equal(t, uint64(3_000_000), byKey[string(captureCred(2))])
}

// runSwitchScenario captures epochs 2 and 3 with early and epochs 4 and 5
// with late over one database, calling switchOver between the two. Between the captures one credential leaves,
// one is new and one changes stake, and another changes in epoch 5.
func runSwitchScenario(
	t *testing.T,
	db *database.Database,
	early, late *snapshot.Manager,
	switchOver func(),
) {
	t.Helper()
	seed := seedCaptureDB(t, db)
	captureBoundary(t, db, early, 2)
	captureBoundary(t, db, early, 3)
	// Credential 5 leaves, 1 gains stake, 6 delegates for the first time.
	leaving := types.UtxoKey{
		TxId:      bytes.Repeat([]byte{byte(5 + 1)}, 32),
		OutputIdx: 5,
	}
	leaving.TxId[0], leaving.TxId[1] = 30, 0
	require.NoError(t, db.MarkUtxosDeletedAtSlot(
		context.Background(), nil, []types.UtxoKey{leaving}, 3_100,
	))
	addCaptureUtxo(t, db, 1, 3_100, 500_000)
	require.NoError(t, db.CreateAccount(
		context.Background(), nil, &models.Account{
			StakingKey: captureCred(6), AddedSlot: 3_100, Active: true,
			Pool: seed.pool,
		},
	))
	addCaptureUtxo(t, db, 6, 3_100, 4_000_000)
	switchOver()
	captureBoundary(t, db, late, 4)
	addCaptureUtxo(t, db, 2, 4_100, 250_000)
	captureBoundary(t, db, late, 5)
}

// An IndexerDB that stored earlier epochs as spans keeps every reader exact
// once later epochs are stored as full rows: the span still open from epoch 3
// adds nothing to the epochs after it.
func TestIndexerSwitchFromSpansToFullRows(t *testing.T) {
	t.Parallel()
	indexer, mixed := newRewardDeriver(t)
	runSwitchScenario(t, mixed, snapshot.NewManager(
		dbadapter.New(mixed), nil, nil,
	), indexer.snap, func() { indexer.fullRowStakeInputs.Store(true) })

	control, err := dbtest.NewReleasedDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	plain := snapshot.NewManager(dbadapter.New(control), nil, nil)
	runSwitchScenario(t, control, plain, plain, func() {})

	require.True(t, stakeSetIsDelta(t, mixed, 3), "epoch 3 is not spans")
	require.False(t, stakeSetIsDelta(t, mixed, 4), "epoch 4 is not full rows")
	require.False(t, stakeSetIsDelta(t, mixed, 5), "epoch 5 is not full rows")

	pool := bytes.Repeat([]byte{0x70}, 28)
	delegators := map[uint64]int{2: 6, 3: 6, 4: 6, 5: 6}
	for epoch := uint64(2); epoch <= 5; epoch++ {
		want := readStakeInputs(t, control, epoch)
		require.Len(t, want, delegators[epoch], "epoch %d", epoch)
		require.Equalf(t, want, readStakeInputs(t, mixed, epoch),
			"epoch %d stake inputs", epoch)
		ranged, err := mixed.Metadata().GetRewardStakeInputsInPoolKeyHashRange(
			epoch, pool, pool, nil,
		)
		require.NoError(t, err)
		require.Len(t, ranged, delegators[epoch], "epoch %d pool range", epoch)
	}
	history, ok := mixed.Metadata().(metadata.HistoryStore)
	require.True(t, ok)
	for epoch := uint64(4); epoch <= 5; epoch++ {
		_, total, err := history.GetEpochStakes(epoch, nil, 100, 0, nil)
		require.NoError(t, err)
		require.Equal(t, delegators[epoch], total, "epoch %d stakes", epoch)
		_, total, err = history.GetEpochStakes(epoch, pool, 100, 0, nil)
		require.NoError(t, err)
		require.Equal(
			t,
			delegators[epoch],
			total,
			"epoch %d pool stakes",
			epoch,
		)
	}
	// Epochs each credential is delegated in.
	delegatedIn := map[int][]uint64{
		0: {2, 3, 4, 5}, 1: {2, 3, 4, 5}, 2: {2, 3, 4, 5},
		3: {2, 3, 4, 5}, 4: {2, 3, 4, 5}, 5: {2, 3}, 6: {4, 5},
	}
	controlHistory, ok := control.Metadata().(metadata.HistoryStore)
	require.True(t, ok)
	for i, epochs := range delegatedIn {
		got, total, err := history.GetAccountStakeHistory(
			0, captureCred(i), 6, 100, 0, "asc", nil,
		)
		require.NoError(t, err)
		want, _, err := controlHistory.GetAccountStakeHistory(
			0, captureCred(i), 6, 100, 0, "asc", nil,
		)
		require.NoError(t, err)
		require.Equalf(t, want, got, "credential %d history", i)
		require.Equalf(t, len(epochs), total, "credential %d total", i)
		seen := make([]uint64, 0, len(got))
		for _, row := range got {
			require.Equal(t, pool, row.PoolKeyHash)
			seen = append(seen, row.Epoch)
		}
		require.Equalf(t, epochs, seen, "credential %d epochs", i)
	}
}

// requireSwitchReadersMatch compares every reader of the stake inputs of mixed
// with control.
func requireSwitchReadersMatch(
	t *testing.T,
	mixed, control *database.Database,
) {
	t.Helper()
	pool := bytes.Repeat([]byte{0x70}, 28)
	history, ok := mixed.Metadata().(metadata.HistoryStore)
	require.True(t, ok)
	controlHistory, ok := control.Metadata().(metadata.HistoryStore)
	require.True(t, ok)
	for epoch := uint64(2); epoch <= 5; epoch++ {
		want := readStakeInputs(t, control, epoch)
		require.Len(t, want, 6, "epoch %d", epoch)
		require.Equalf(t, want, readStakeInputs(t, mixed, epoch),
			"epoch %d stake inputs", epoch)
		ranged, err := mixed.Metadata().GetRewardStakeInputsInPoolKeyHashRange(
			epoch, pool, pool, nil,
		)
		require.NoError(t, err)
		require.Len(t, ranged, 6, "epoch %d pool range", epoch)
		_, total, err := history.GetEpochStakes(epoch, nil, 100, 0, nil)
		require.NoError(t, err)
		require.Equal(t, 6, total, "epoch %d stakes", epoch)
		_, total, err = history.GetEpochStakes(epoch, pool, 100, 0, nil)
		require.NoError(t, err)
		require.Equal(t, 6, total, "epoch %d pool stakes", epoch)
	}
	for i := range 7 {
		got, gotTotal, err := history.GetAccountStakeHistory(
			0, captureCred(i), 6, 100, 0, "asc", nil,
		)
		require.NoError(t, err)
		want, wantTotal, err := controlHistory.GetAccountStakeHistory(
			0, captureCred(i), 6, 100, 0, "asc", nil,
		)
		require.NoError(t, err)
		require.NotEmpty(t, want, "credential %d has no history", i)
		require.Equalf(t, want, got, "credential %d history", i)
		require.Equalf(t, wantTotal, gotTotal, "credential %d total", i)
	}
}

// Epochs saved as full rows while the cycle was open and as spans once it
// closed keep every reader exact.
func TestIndexerSwitchFromFullRowsToSpans(t *testing.T) {
	t.Parallel()
	indexer, mixed := newRewardDeriver(t)
	indexer.fullRowStakeInputs.Store(true)
	runSwitchScenario(t, mixed, indexer.snap, indexer.snap, func() {
		indexer.fullRowStakeInputs.Store(false)
	})

	control, err := dbtest.NewReleasedDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	plain := snapshot.NewManager(dbadapter.New(control), nil, nil)
	runSwitchScenario(t, control, plain, plain, func() {})

	require.False(t, stakeSetIsDelta(t, mixed, 2), "epoch 2 is not full rows")
	require.False(t, stakeSetIsDelta(t, mixed, 3), "epoch 3 is not full rows")
	require.True(t, stakeSetIsDelta(t, mixed, 4), "epoch 4 is not spans")
	require.True(t, stakeSetIsDelta(t, mixed, 5), "epoch 5 is not spans")
	requireSwitchReadersMatch(t, mixed, control)
}

// A capture saves spans while the cycle is closed and full rows while it is
// open, and no epoch holds both.
func TestIndexerStakeInputStorageFollowsTheCycle(t *testing.T) {
	t.Parallel()
	indexer, db := newRewardDeriver(t)
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	count := func(query string, epoch uint64) int {
		t.Helper()
		var n int
		require.NoError(t, raw.QueryRow(query, epoch).Scan(&n))
		return n
	}
	const fullRows = "SELECT COUNT(*) FROM reward_stake_input WHERE epoch = ?"
	const marks = "SELECT COUNT(*) FROM reward_stake_input_epoch WHERE epoch = ?"
	seedCaptureDB(t, db)

	captureBoundary(t, db, indexer.snap, 2)
	require.Zero(t, count(fullRows, 2), "closed cycle wrote full rows")
	require.Equal(t, 1, count(marks, 2), "closed cycle wrote no span mark")

	indexer.fullRowStakeInputs.Store(true)
	captureBoundary(t, db, indexer.snap, 3)
	require.Equal(t, 6, count(fullRows, 3), "open cycle wrote no full rows")
	require.Zero(t, count(marks, 3), "open cycle wrote a span mark")
	captureBoundary(t, db, indexer.snap, 4)
	require.Equal(t, 6, count(fullRows, 4), "open cycle wrote no full rows")
	require.Zero(t, count(marks, 4), "open cycle wrote a span mark")

	indexer.fullRowStakeInputs.Store(false)
	captureBoundary(t, db, indexer.snap, 5)
	require.Zero(t, count(fullRows, 5), "closed cycle wrote full rows")
	require.Equal(t, 1, count(marks, 5), "closed cycle wrote no span mark")
}

// Every capture empties the dirty set, whichever way it stores the inputs,
// and an open cycle leaves no usable base for the next capture.
func TestIndexerCaptureClearsDirtyCredentials(t *testing.T) {
	t.Parallel()
	for _, open := range []bool{false, true} {
		t.Run(
			map[bool]string{false: "closed", true: "open"}[open],
			func(t *testing.T) {
				t.Parallel()
				indexer, db := newRewardDeriver(t)
				raw, err := dbtest.RawSQLiteMetadata(t, db)
				require.NoError(t, err)
				dirty := func() int {
					t.Helper()
					var n int
					require.NoError(t, raw.QueryRow(
						"SELECT COUNT(*) FROM reward_stake_dirty",
					).Scan(&n))
					return n
				}
				seedCaptureDB(t, db)
				require.NotZero(t, dirty(), "seeding marked nothing dirty")
				indexer.fullRowStakeInputs.Store(open)
				captureBoundary(t, db, indexer.snap, 2)
				require.Zero(t, dirty(), "the capture left dirty credentials")
			},
		)
	}
}

// The writer tells the deriver whether the cycle is open when it opens and
// closes it.
func TestWriterTellsTheDeriverTheCycleState(t *testing.T) {
	t.Parallel()
	d, _ := newRewardDeriver(t)
	store := newTestStore(t)
	w := NewWriter(store, newFakeChain(30, "a"), &syncRowIndexer{}, nil, 5).
		WithDeferredIndexes(12, 6).WithDeriver(d)
	require.False(t, d.fullRowStakeInputs.Load())

	require.NoError(t, w.manageDeferredIndexes(
		t.Context(), indexerdb.Tip{}, ochainsync.Tip{BlockNumber: 30},
	))
	require.True(t, d.fullRowStakeInputs.Load(), "cycle opened")

	require.NoError(t, w.manageDeferredIndexes(
		t.Context(), indexerdb.Tip{Hash: []byte{1}, BlockNumber: 28},
		ochainsync.Tip{BlockNumber: 30},
	))
	require.False(t, d.fullRowStakeInputs.Load(), "cycle closed")
}
