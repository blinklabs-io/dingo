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
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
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
) {
	t.Helper()
	txID := bytes.Repeat([]byte{byte(i + 1)}, 32)
	txID[0], txID[1] = byte(slot), byte(slot>>8)
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId: txID, OutputIdx: uint32(i), StakingKey: captureCred(i),
		Address: []byte("addr_test1capture"),
		Amount:  types.Uint64(amount), AddedSlot: slot,
	}))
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

// The IndexerDB stores each epoch's stake inputs as full rows, not as spans,
// and every reader returns the distribution the span storage returns.
func TestIndexerCapturesStakeInputsAsFullRows(t *testing.T) {
	t.Parallel()
	indexer, indexerDB := newRewardDeriver(t)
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
