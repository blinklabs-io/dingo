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

package server_test

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/midnight"
	"github.com/blinklabs-io/dingo/midnight/server"
	"github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeSlotTimer is a linear slot/time mapping used so tests don't depend on
// real Cardano genesis configuration. Slot 0 maps to fakeGenesis; each slot
// is one second.
type fakeSlotTimer struct{}

const fakeGenesisUnix = int64(1_600_000_000)

func (fakeSlotTimer) SlotToTime(slot uint64) (time.Time, error) {
	return time.Unix(fakeGenesisUnix, 0).
			Add(time.Duration(slot) * time.Second),
		nil
}

func (fakeSlotTimer) TimeToSlot(t time.Time) (uint64, error) {
	delta := max(t.Unix()-fakeGenesisUnix, 0)
	return uint64(delta), nil
}

// newTestDatabase returns an IndexerDB, the database the node serves
// Midnight from, with a wide-open epoch row (epoch 0 covers every slot used
// by these tests) plus fakeSlotTimer as the server's SlotTimer.
func newTestDatabase(t *testing.T) *database.Database {
	t.Helper()
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: "",
	})
	require.NoError(t, err)
	db, err := dbtest.NewIndexerDatabase(t, consensus, dbtest.IndexerOptions{})
	require.NoError(t, err)
	consensusDBs.Store(db, consensus)
	// testing keeps a finished test's cleanups reachable until the run
	// ends; dropping the reference lets the closed database be collected.
	closing := db
	t.Cleanup(func() {
		key := closing
		closing = nil
		consensusDBs.Delete(key)
	})
	require.NoError(t, db.SetEpoch(
		0, 0,
		[]byte("epoch-0-nonce"), nil, nil, nil,
		0, 1000, math.MaxInt32,
		nil,
	))
	return db
}

// consensusDBs maps each IndexerDB newTestDatabase returns to the ledger's
// database beside it, which owns the blocks the IndexerDB reads.
var consensusDBs sync.Map

// archives maps each IndexerDB to the payload archive its store reads from.
var archives sync.Map

// createBlock stores blk in the ledger's database beside the IndexerDB db.
func createBlock(t *testing.T, db *database.Database, blk models.Block) {
	t.Helper()
	consensus, ok := consensusDBs.Load(db)
	require.True(t, ok, "db is not an IndexerDB from newTestDatabase")
	require.NoError(t, consensus.(*database.Database).BlockCreate(blk, nil))
}

// insertPlaceholderBlock uses a body the handlers never decode; they need
// only Number, Hash, and Slot. Explicit sparse IDs avoid inserting every
// intermediate block.
func insertPlaceholderBlock(
	t *testing.T,
	db *database.Database,
	number, slot uint64,
	hashByte byte,
) models.Block {
	t.Helper()
	hash := make([]byte, 32)
	hash[0] = hashByte
	blk := models.Block{
		ID:     number + database.BlockInitialIndex,
		Number: number,
		Slot:   slot,
		Hash:   hash,
		Cbor:   []byte{0x01},
		Type:   1,
	}
	createBlock(t, db, blk)
	return blk
}

// loadRealTestBlock loads one decodable block from the shared conformance
// fixtures, for the one test (GetBlockByHash) that needs a real TxCount.
func loadRealTestBlock(t *testing.T) models.Block {
	t.Helper()
	imm, err := immutable.New("../../database/immutable/testdata")
	require.NoError(t, err)
	it, err := imm.BlocksFromPoint(ocommon.Point{})
	require.NoError(t, err)
	defer it.Close()
	b, err := it.Next()
	require.NoError(t, err)
	require.NotNil(t, b)
	lb, err := ledger.NewBlockFromCbor(b.Type, b.Cbor)
	require.NoError(t, err)
	return models.Block{
		Hash:     lb.Hash().Bytes(),
		PrevHash: lb.PrevHash().Bytes(),
		Cbor:     b.Cbor,
		Slot:     lb.SlotNumber(),
		Number:   lb.BlockNumber(),
		Type:     uint(lb.Type()),
	}
}

func dialClient(t *testing.T, addr string) midnight.MidnightStateClient {
	t.Helper()
	return midnight.NewMidnightStateClient(dial(t, addr))
}

func callCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestGetTechnicalCommitteeDatum_AtOrBefore seeds three historical rows and
// verifies the "latest at or before the requested block" query picks the
// correct row, including the not-found case before the first row.
func TestGetTechnicalCommitteeDatum_AtOrBefore(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	for i, blockNumber := range []uint64{10, 20, 30} {
		require.NoError(
			t,
			midnightWriter(t, db).InsertGovernanceDatum(
				&models.MidnightGovernanceDatum{
					DatumType:   models.MidnightGovernanceDatumTypeTechnicalCommittee,
					TxHash:      []byte{byte(i), 1, 2, 3},
					OutputIndex: 0,
					Datum:       []byte{byte('a' + i)},
					BlockNumber: blockNumber,
				},
			),
		)
	}
	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	_, err := client.GetTechnicalCommitteeDatum(
		callCtx(t),
		&midnight.TechnicalCommitteeDatumRequest{BlockNumber: 5},
	)
	require.Equal(
		t,
		codes.NotFound,
		status.Code(err),
		"before the first row must be NotFound",
	)

	resp, err := client.GetTechnicalCommitteeDatum(
		callCtx(t),
		&midnight.TechnicalCommitteeDatumRequest{BlockNumber: 25},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(20), resp.GetSourceBlockNumber())
	require.Equal(t, []byte{'b'}, resp.GetDatum())

	resp, err = client.GetTechnicalCommitteeDatum(
		callCtx(t),
		&midnight.TechnicalCommitteeDatumRequest{BlockNumber: 1000},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(30), resp.GetSourceBlockNumber())
	require.Equal(t, []byte{'c'}, resp.GetDatum())
}

// TestGetCouncilDatum_DistinctFromTechnicalCommittee verifies the two
// governance datum RPCs are scoped by datum_type and don't cross-contaminate.
func TestGetCouncilDatum_DistinctFromTechnicalCommittee(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	require.NoError(
		t,
		midnightWriter(t, db).InsertGovernanceDatum(
			&models.MidnightGovernanceDatum{
				DatumType:   models.MidnightGovernanceDatumTypeTechnicalCommittee,
				TxHash:      []byte{1, 2, 3, 4},
				OutputIndex: 0,
				Datum:       []byte("tc"),
				BlockNumber: 10,
			},
		),
	)
	require.NoError(
		t,
		midnightWriter(t, db).InsertGovernanceDatum(
			&models.MidnightGovernanceDatum{
				DatumType:   models.MidnightGovernanceDatumTypeCouncil,
				TxHash:      []byte{5, 6, 7, 8},
				OutputIndex: 0,
				Datum:       []byte("council"),
				BlockNumber: 10,
			},
		),
	)
	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetCouncilDatum(
		callCtx(t),
		&midnight.CouncilDatumRequest{BlockNumber: 100},
	)
	require.NoError(t, err)
	require.Equal(t, []byte("council"), resp.GetDatum())
}

// TestGetAriadneParameters_AtOrBefore mirrors the governance-datum at-or-
// before semantics but against midnight_ariadne_params, keyed by epoch.
func TestGetAriadneParameters_AtOrBefore(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	for i, epoch := range []uint64{1, 2, 3} {
		require.NoError(
			t,
			midnightWriter(t, db).UpsertAriadneParams(
				&models.MidnightAriadneParams{
					Epoch: epoch,
					Datum: []byte{byte('a' + i)},
				},
			),
		)
	}
	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	_, err := client.GetAriadneParameters(
		callCtx(t),
		&midnight.AriadneParametersRequest{Epoch: 0},
	)
	require.Equal(t, codes.NotFound, status.Code(err))

	resp, err := client.GetAriadneParameters(
		callCtx(t),
		&midnight.AriadneParametersRequest{Epoch: 2},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(2), resp.GetSourceEpoch())
	require.Equal(t, []byte{'b'}, resp.GetDatum())

	resp, err = client.GetAriadneParameters(
		callCtx(t),
		&midnight.AriadneParametersRequest{Epoch: 50},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(3), resp.GetSourceEpoch())
}

func TestGetEpochNonce(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	require.NoError(
		t,
		db.SetEpoch(
			100,
			1,
			[]byte("epoch-1-nonce"),
			nil,
			nil,
			nil,
			0,
			1000,
			100,
			nil,
		),
	)
	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetEpochNonce(
		callCtx(t),
		&midnight.EpochNonceRequest{Epoch: 1},
	)
	require.NoError(t, err)
	require.Equal(t, []byte("epoch-1-nonce"), resp.GetNonce())

	_, err = client.GetEpochNonce(
		callCtx(t),
		&midnight.EpochNonceRequest{Epoch: 999},
	)
	require.Equal(t, codes.NotFound, status.Code(err))
}

// candidateEntryCbor mirrors midnight/indexer.CandidateEntry's CBOR shape so
// this test can seed a snapshot without importing the indexer package.
type candidateEntryCbor struct {
	TxHash      []byte `cbor:"1,keyasint"`
	OutputIndex uint32 `cbor:"2,keyasint"`
	Datum       []byte `cbor:"3,keyasint"`
}

// candidateInputRefCbor mirrors midnight/indexer.CandidateInputRef's CBOR
// shape so this test can seed registration rows without importing the
// indexer package.
type candidateInputRefCbor struct {
	TxHash []byte `cbor:"1,keyasint"`
	Index  uint32 `cbor:"2,keyasint"`
}

func TestGetEpochCandidates_CandidatesAndStakeDistribution(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	entries := []candidateEntryCbor{
		{TxHash: []byte{0xAA}, OutputIndex: 0, Datum: []byte("candidate-a")},
		{TxHash: []byte{0xBB}, OutputIndex: 1, Datum: []byte("candidate-b")},
	}
	blob, err := cbor.Marshal(entries)
	require.NoError(t, err)
	require.NoError(
		t,
		midnightWriter(t, db).UpsertEpochCandidates(
			&models.MidnightEpochCandidates{
				Epoch:          7,
				BlockNumber:    700,
				CandidatesCbor: blob,
			},
		),
	)

	// Registration provenance is looked up separately from the snapshot, by
	// (tx_hash, output_index); seed one row per candidate with distinct
	// block/slot/tx-index/inputs so the assertions below can't pass by
	// accident (e.g. by reading the same field twice).
	inputsA, err := cbor.Marshal(
		[]candidateInputRefCbor{{TxHash: []byte{0x11}, Index: 2}},
	)
	require.NoError(t, err)
	inputsB, err := cbor.Marshal([]candidateInputRefCbor{
		{TxHash: []byte{0x22}, Index: 0},
		{TxHash: []byte{0x33}, Index: 5},
	})
	require.NoError(t, err)
	require.NoError(
		t,
		db.Metadata().
			InsertMidnightCommitteeCandidateRegistration(nil, &models.MidnightCommitteeCandidateRegistration{
				TxHash: []byte{0xAA}, OutputIndex: 0,
				BlockNumber: 701, SlotNumber: 7010, TxIndex: 3,
				TxInputsCbor: inputsA,
			}),
	)
	require.NoError(
		t,
		db.Metadata().
			InsertMidnightCommitteeCandidateRegistration(nil, &models.MidnightCommitteeCandidateRegistration{
				TxHash: []byte{0xBB}, OutputIndex: 1,
				BlockNumber: 702, SlotNumber: 7020, TxIndex: 4,
				TxInputsCbor: inputsB,
			}),
	)

	require.NoError(
		t,
		db.Metadata().SavePoolStakeSnapshots([]*models.PoolStakeSnapshot{
			{
				Epoch:          7,
				SnapshotType:   models.PoolStakeSnapshotTypeMark,
				PoolKeyHash:    []byte{0x02},
				TotalStake:     200,
				DelegatorCount: 1,
				CapturedSlot:   1,
			},
			{
				Epoch:          7,
				SnapshotType:   models.PoolStakeSnapshotTypeMark,
				PoolKeyHash:    []byte{0x01},
				TotalStake:     100,
				DelegatorCount: 1,
				CapturedSlot:   1,
			},
		}, nil),
	)

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetEpochCandidates(
		callCtx(t),
		&midnight.EpochCandidatesRequest{Epoch: 7},
	)
	require.NoError(t, err)
	require.Len(t, resp.GetCandidates(), 2)

	c0 := resp.GetCandidates()[0]
	require.Equal(t, []byte("candidate-a"), c0.GetFullDatum())
	require.Equal(t, uint64(7), c0.GetEpochNumber())
	require.Equal(t, uint64(701), c0.GetBlockNumber())
	require.Equal(t, uint64(7010), c0.GetSlotNumber())
	require.Equal(t, uint32(3), c0.GetTxIndex())
	require.Len(t, c0.GetTxInputs(), 1)
	require.Equal(t, []byte{0x11}, c0.GetTxInputs()[0].GetTxHash())
	require.Equal(t, uint32(2), c0.GetTxInputs()[0].GetIndex())

	c1 := resp.GetCandidates()[1]
	require.Equal(t, []byte("candidate-b"), c1.GetFullDatum())
	require.Equal(t, uint64(702), c1.GetBlockNumber())
	require.Equal(t, uint64(7020), c1.GetSlotNumber())
	require.Equal(t, uint32(4), c1.GetTxIndex())
	require.Len(t, c1.GetTxInputs(), 2)
	require.Equal(t, []byte{0x22}, c1.GetTxInputs()[0].GetTxHash())
	require.Equal(t, uint32(0), c1.GetTxInputs()[0].GetIndex())
	require.Equal(t, []byte{0x33}, c1.GetTxInputs()[1].GetTxHash())
	require.Equal(t, uint32(5), c1.GetTxInputs()[1].GetIndex())

	require.Len(t, resp.GetStakeDistribution(), 2)
	// Sorted by pool key hash ascending: 0x01 before 0x02.
	require.Equal(t, []byte{0x01}, resp.GetStakeDistribution()[0].GetPoolHash())
	require.Equal(t, uint64(100), resp.GetStakeDistribution()[0].GetStake())
	require.Equal(t, []byte{0x02}, resp.GetStakeDistribution()[1].GetPoolHash())

	_, err = client.GetEpochCandidates(
		callCtx(t),
		&midnight.EpochCandidatesRequest{Epoch: 999},
	)
	require.Equal(t, codes.NotFound, status.Code(err))
}

// setIndexerTip records an IndexerDB tip at block number in db.
func setIndexerTip(t *testing.T, db *database.Database, number uint64) {
	t.Helper()
	require.NoError(t, writeIndexerTip(db, number))
}

func writeIndexerTip(db *database.Database, number uint64) error {
	return db.SetSyncState(
		indexerdb.TipSyncKey,
		fmt.Sprintf(
			"%d:%d:%s",
			number*10,
			number,
			hex.EncodeToString(hashForByte(byte(number))),
		),
		nil,
	)
}

// indexerTipFunc reads db's IndexerDB tip outside any transaction, as the
// node's bounded database does.
func indexerTipFunc(db *database.Database) server.TipFunc {
	return func(context.Context) (uint64, uint64, bool, error) {
		value, err := db.GetSyncState(indexerdb.TipSyncKey, nil)
		if err != nil {
			return 0, 0, false, err
		}
		tip, err := indexerdb.DecodeTip(value)
		if err != nil {
			return 0, 0, false, err
		}
		return tip.Slot, tip.BlockNumber, !tip.IsZero(), nil
	}
}

func saveEpochStake(db *database.Database, epoch, stake uint64) error {
	return db.Metadata().SavePoolStakeSnapshots([]*models.PoolStakeSnapshot{{
		Epoch:          epoch,
		SnapshotType:   models.PoolStakeSnapshotTypeMark,
		PoolKeyHash:    []byte{0x01},
		TotalStake:     types.Uint64(stake),
		DelegatorCount: 1,
		CapturedSlot:   1,
	}}, nil)
}

func upsertCandidateSnapshot(
	t *testing.T,
	db *database.Database,
	epoch, blockNumber uint64,
) {
	t.Helper()
	blob, err := cbor.Marshal([]candidateEntryCbor{
		{TxHash: []byte{0xAA}, OutputIndex: 0, Datum: []byte("candidate-a")},
	})
	require.NoError(t, err)
	require.NoError(t, midnightWriter(t, db).UpsertEpochCandidates(
		&models.MidnightEpochCandidates{
			Epoch: epoch, BlockNumber: blockNumber, CandidatesCbor: blob,
		},
	))
}

// TestGetEpochCandidates_WaitsForIndexedStakeDistribution covers a candidate
// snapshot the Midnight indexer wrote before the IndexerDB writer reached its
// block: the epoch's stake rows may not exist yet, so the answer is
// Unavailable rather than candidates paired with an empty distribution. Once
// the tip covers the snapshot block, an empty distribution is a real one.
func TestGetEpochCandidates_WaitsForIndexedStakeDistribution(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	upsertCandidateSnapshot(t, db, 7, 700)
	upsertCandidateSnapshot(t, db, 8, 800)
	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database: server.NewBoundedDatabase(
				server.NewDatabase(db),
				indexerTipFunc(db),
			),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)
	get := func(epoch uint64) (*midnight.EpochCandidatesResponse, error) {
		return client.GetEpochCandidates(
			callCtx(t),
			&midnight.EpochCandidatesRequest{Epoch: epoch},
		)
	}

	_, err := get(7)
	require.Equal(t, codes.Unavailable, status.Code(err), "nothing indexed")

	setIndexerTip(t, db, 699)
	_, err = get(7)
	require.Equal(t, codes.Unavailable, status.Code(err), "tip below snapshot")

	setIndexerTip(t, db, 700)
	resp, err := get(7)
	require.NoError(t, err, "indexed and empty")
	require.Len(t, resp.GetCandidates(), 1)
	require.Empty(t, resp.GetStakeDistribution())

	_, err = get(8)
	require.Equal(t, codes.Unavailable, status.Code(err), "later epoch")

	require.NoError(t, saveEpochStake(db, 8, 100))
	setIndexerTip(t, db, 800)
	resp, err = get(8)
	require.NoError(t, err, "indexed and populated")
	require.Len(t, resp.GetCandidates(), 1)
	require.Len(t, resp.GetStakeDistribution(), 1)
	require.Equal(t, uint64(100), resp.GetStakeDistribution()[0].GetStake())

	setIndexerTip(t, db, 799)
	_, err = get(8)
	require.Equal(t, codes.Unavailable, status.Code(err), "tip rolled back")

	_, err = get(999)
	require.Equal(t, codes.NotFound, status.Code(err))
}

// TestGetEpochCandidates_RollbackAndReplayDuringRequestIsUnavailable covers a
// rollback below the snapshot block that commits before the read snapshot
// opens, and a replay back to the same tip that commits during the read. The
// tip outside the snapshot is the same before and after the request, but the
// snapshot holds the rolled-back state without the epoch's stake rows.
func TestGetEpochCandidates_RollbackAndReplayDuringRequestIsUnavailable(
	t *testing.T,
) {
	t.Parallel()
	db := newTestDatabase(t)
	upsertCandidateSnapshot(t, db, 8, 800)
	require.NoError(t, saveEpochStake(db, 8, 100))
	setIndexerTip(t, db, 800)
	var (
		rolledBack, replayed bool
		hookErr              error
	)
	addr := startTestServerWithConfig(t, server.Config{
		Database: server.NewBoundedDatabase(
			&replayingDatabase{
				MidnightDatabase: server.NewDatabase(db),
				before: func() {
					rolledBack = true
					hookErr = errors.Join(
						hookErr,
						db.Metadata().DeletePoolStakeSnapshotsForEpoch(
							8, models.PoolStakeSnapshotTypeMark, nil,
						),
						writeIndexerTip(db, 799),
					)
				},
				replace: func() {
					replayed = true
					hookErr = errors.Join(
						hookErr,
						saveEpochStake(db, 8, 100),
						writeIndexerTip(db, 800),
					)
				},
			},
			indexerTipFunc(db),
		),
		SlotTimer: fakeSlotTimer{},
	})
	_, err := dialClient(t, addr).GetEpochCandidates(
		callCtx(t),
		&midnight.EpochCandidatesRequest{Epoch: 8},
	)
	require.True(t, rolledBack, "the rollback never ran")
	require.True(t, replayed, "the replay never ran")
	require.NoError(t, hookErr)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// TestGetEpochCandidates_TipReachedDuringRequestIsUnavailable covers a tip
// that reaches the snapshot block only after the read snapshot opened: the
// stake rows committed with that tip are not in the snapshot, so the answer
// is Unavailable rather than candidates paired with an empty distribution.
func TestGetEpochCandidates_TipReachedDuringRequestIsUnavailable(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	upsertCandidateSnapshot(t, db, 8, 800)
	setIndexerTip(t, db, 799)
	var (
		replayed bool
		hookErr  error
	)
	addr := startTestServerWithConfig(t, server.Config{
		Database: server.NewBoundedDatabase(
			&replayingDatabase{
				MidnightDatabase: server.NewDatabase(db),
				replace: func() {
					replayed = true
					hookErr = errors.Join(
						saveEpochStake(db, 8, 100),
						writeIndexerTip(db, 800),
					)
				},
			},
			indexerTipFunc(db),
		),
		SlotTimer: fakeSlotTimer{},
	})
	_, err := dialClient(t, addr).GetEpochCandidates(
		callCtx(t),
		&midnight.EpochCandidatesRequest{Epoch: 8},
	)
	require.True(t, replayed, "the replay never ran")
	require.NoError(t, hookErr)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// TestGetEpochCandidates_MissingRegistrationLeavesProvenanceZero documents
// the graceful-degradation path: a candidate present in the snapshot but
// with no matching registration row (which should not happen given the
// indexer's write-before-track invariant, but could for a pre-migration
// snapshot) still returns successfully with its datum/UTxO identity intact,
// just without block/slot/tx-index/inputs.
func TestGetEpochCandidates_MissingRegistrationLeavesProvenanceZero(
	t *testing.T,
) {
	t.Parallel()
	db := newTestDatabase(t)
	entries := []candidateEntryCbor{
		{TxHash: []byte{0xCC}, OutputIndex: 0, Datum: []byte("candidate-c")},
	}
	blob, err := cbor.Marshal(entries)
	require.NoError(t, err)
	require.NoError(
		t,
		midnightWriter(t, db).UpsertEpochCandidates(
			&models.MidnightEpochCandidates{
				Epoch:          9,
				BlockNumber:    900,
				CandidatesCbor: blob,
			},
		),
	)
	// Deliberately no InsertMidnightCommitteeCandidateRegistration call.

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetEpochCandidates(
		callCtx(t),
		&midnight.EpochCandidatesRequest{Epoch: 9},
	)
	require.NoError(t, err)
	require.Len(t, resp.GetCandidates(), 1)
	c := resp.GetCandidates()[0]
	require.Equal(t, []byte("candidate-c"), c.GetFullDatum())
	require.Equal(t, uint64(9), c.GetEpochNumber())
	require.Equal(t, uint64(0), c.GetBlockNumber())
	require.Equal(t, uint64(0), c.GetSlotNumber())
	require.Equal(t, uint32(0), c.GetTxIndex())
	require.Empty(t, c.GetTxInputs())
}

// TestEmptyConfigImplementedRPCsReturnFailedPrecondition verifies that a
// server started without a Database/SlotTimer (server.New(server.Config{}),
// as the health/reflection/lifecycle tests do) answers every implemented RPC
// with a clean FailedPrecondition status instead of nil-panicking on a
// missing backend. An unimplemented RPC must still return Unimplemented.
func TestEmptyConfigImplementedRPCsReturnFailedPrecondition(t *testing.T) {
	t.Parallel()
	addr := startTestServerWithConfig(t, server.Config{})
	client := dialClient(t, addr)

	implemented := map[string]func(context.Context) error{
		"GetTechnicalCommitteeDatum": func(ctx context.Context) error {
			_, err := client.GetTechnicalCommitteeDatum(
				ctx,
				&midnight.TechnicalCommitteeDatumRequest{},
			)
			return err
		},
		"GetCouncilDatum": func(ctx context.Context) error {
			_, err := client.GetCouncilDatum(
				ctx,
				&midnight.CouncilDatumRequest{},
			)
			return err
		},
		"GetAriadneParameters": func(ctx context.Context) error {
			_, err := client.GetAriadneParameters(
				ctx,
				&midnight.AriadneParametersRequest{},
			)
			return err
		},
		"GetEpochNonce": func(ctx context.Context) error {
			_, err := client.GetEpochNonce(ctx, &midnight.EpochNonceRequest{})
			return err
		},
		"GetEpochCandidates": func(ctx context.Context) error {
			_, err := client.GetEpochCandidates(
				ctx,
				&midnight.EpochCandidatesRequest{},
			)
			return err
		},
		"GetBlockByHash": func(ctx context.Context) error {
			_, err := client.GetBlockByHash(ctx, &midnight.BlockByHashRequest{})
			return err
		},
		"GetLatestBlock": func(ctx context.Context) error {
			_, err := client.GetLatestBlock(ctx, &midnight.LatestBlockRequest{})
			return err
		},
		"GetStableBlock": func(ctx context.Context) error {
			_, err := client.GetStableBlock(ctx, &midnight.StableBlockRequest{})
			return err
		},
		"GetLatestStableBlock": func(ctx context.Context) error {
			_, err := client.GetLatestStableBlock(
				ctx,
				&midnight.LatestStableBlockRequest{},
			)
			return err
		},
	}
	for name, call := range implemented {
		err := call(callCtx(t))
		require.Error(t, err, "%s must error on empty config", name)
		require.Equal(t, codes.FailedPrecondition, status.Code(err),
			"%s must return FailedPrecondition, not panic/other", name)
	}

	// Unimplemented RPCs are unaffected by the missing backend.
	_, err := client.GetAssetCreates(
		callCtx(t),
		&midnight.AssetCreatesRequest{},
	)
	require.Equal(t, codes.Unimplemented, status.Code(err))
}

func TestGetLatestBlock(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	insertPlaceholderBlock(t, db, 1, 1, 0x01)
	tip := insertPlaceholderBlock(t, db, 2, 2, 0x02)

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetLatestBlock(
		callCtx(t),
		&midnight.LatestBlockRequest{},
	)
	require.NoError(t, err)
	require.Equal(t, uint32(tip.Number), resp.GetBlock().GetBlockNumber())
	require.Equal(t, tip.Hash, resp.GetBlock().GetBlockHash())
	require.Equal(t, tip.Slot, resp.GetBlock().GetSlotNumber())
}

// TestGetLatestBlock_BlockNumberOutOfDomain verifies that a stored block
// number above uint32 range (the Midnight wire type) is rejected with a
// stable, generic Internal error rather than silently wrapping (uint32(v)
// on a value one past math.MaxUint32 truncates to 0).
func TestGetLatestBlock_BlockNumberOutOfDomain(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	badNumber := uint64(math.MaxUint32) + 1
	insertPlaceholderBlock(t, db, badNumber, 1, 0x01)

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	_, err := client.GetLatestBlock(callCtx(t), &midnight.LatestBlockRequest{})
	require.Equal(t, codes.Internal, status.Code(err))
	msg := status.Convert(err).Message()
	require.NotContains(
		t,
		msg,
		"4294967296",
		"internal error must not leak the raw stored value to the client",
	)
}

func TestGetBlockByHash(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	blk := loadRealTestBlock(t)
	createBlock(t, db, blk)
	decoded, err := blk.Decode()
	require.NoError(t, err)
	wantTxCount := len(decoded.Transactions())

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetBlockByHash(
		callCtx(t),
		&midnight.BlockByHashRequest{BlockHash: blk.Hash},
	)
	require.NoError(t, err)
	require.Equal(t, uint32(blk.Number), resp.GetBlockNumber())
	require.Equal(t, blk.Slot, resp.GetSlotNumber())
	require.Equal(t, uint32(wantTxCount), resp.GetTxCount())
	require.Equal(
		t,
		fakeGenesisUnix+int64(blk.Slot),
		resp.GetBlockTimestampUnix(),
	)
	require.Equal(t, uint32(0), resp.GetEpochNumber())

	_, err = client.GetBlockByHash(
		callCtx(t),
		&midnight.BlockByHashRequest{
			BlockHash: []byte("unknown-hash-000000000000000000"),
		},
	)
	require.Equal(t, codes.NotFound, status.Code(err))
}

// praosStabilityOffset returns ceil(3k/f), the Ouroboros Praos randomness/
// settlement stability window, for a given security parameter k and active
// slot coefficient f.
func praosStabilityOffset(k uint64, f float64) uint64 {
	return uint64(math.Ceil(3 * float64(k) / f))
}

// TestStability_MatchesConfiguredKAndF verifies GetStableBlock's boundary
// behaviour (tip - block >= offset) against offsets derived from the 3k/f
// Praos stability-window formula for both a small DevNet-style profile and
// preview testnet's real k/f.
func TestStability_MatchesConfiguredKAndF(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		k    uint64
		f    float64
	}{
		{name: "devnet", k: 10, f: 0.5},
		{name: "preview", k: 432, f: 0.05},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			offset := praosStabilityOffset(tc.k, tc.f)
			db := newTestDatabase(t)
			target := insertPlaceholderBlock(t, db, 1000, 1000, 0xAA)
			tip := insertPlaceholderBlock(t, db, 1000+offset, 1000+offset, 0xBB)

			addr := startTestServerWithConfig(
				t,
				server.Config{
					Database:  server.NewDatabase(db),
					SlotTimer: fakeSlotTimer{},
				},
			)
			client := dialClient(t, addr)

			// Exactly at the offset: stable.
			resp, err := client.GetStableBlock(
				callCtx(t),
				&midnight.StableBlockRequest{
					BlockHash: target.Hash,
					StabilityOffset: uint32(
						offset,
					), //nolint:gosec // test-only, small values
				},
			)
			require.NoError(t, err)
			require.NotNil(
				t,
				resp.GetBlock(),
				"block exactly %d behind tip must be stable",
				offset,
			)
			require.Equal(
				t,
				uint32(target.Number),
				resp.GetBlock().GetBlockNumber(),
			)

			// One more than the offset: not yet stable.
			resp, err = client.GetStableBlock(
				callCtx(t),
				&midnight.StableBlockRequest{
					BlockHash: target.Hash,
					StabilityOffset: uint32(
						offset + 1,
					), //nolint:gosec // test-only, small values
				},
			)
			require.NoError(t, err)
			require.Nil(
				t,
				resp.GetBlock(),
				"block one short of the offset must not be stable",
			)

			// GetLatestStableBlock at the same offset must resolve back to target.
			latestResp, err := client.GetLatestStableBlock(
				callCtx(t),
				&midnight.LatestStableBlockRequest{
					StabilityOffset: uint32(
						offset,
					), //nolint:gosec // test-only, small values
				},
			)
			require.NoError(t, err)
			require.NotNil(t, latestResp.GetBlock())
			require.Equal(
				t,
				uint32(target.Number),
				latestResp.GetBlock().GetBlockNumber(),
			)

			// No block is stable yet when the offset exceeds the whole chain height.
			latestResp, err = client.GetLatestStableBlock(
				callCtx(t),
				&midnight.LatestStableBlockRequest{
					StabilityOffset: uint32(
						tip.Number + 1,
					), //nolint:gosec // test-only, small values
				},
			)
			require.NoError(t, err)
			require.Nil(t, latestResp.GetBlock())
		})
	}
}

// TestGetStableBlock_AsOfTimestamp verifies that AsOfTimestampUnixMillis, when
// set, resolves the "chain tip" to the latest block at or before that
// wall-clock time rather than the live tip.
func TestGetStableBlock_AsOfTimestamp(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	older := insertPlaceholderBlock(t, db, 10, 10, 0x01)
	insertPlaceholderBlock(t, db, 20, 20, 0x02) // newer than the as-of time

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	asOfMillis := uint64(time.Unix(fakeGenesisUnix+15, 0).UnixMilli())
	resp, err := client.GetStableBlock(callCtx(t), &midnight.StableBlockRequest{
		BlockHash:               older.Hash,
		StabilityOffset:         0,
		AsOfTimestampUnixMillis: asOfMillis,
	})
	require.NoError(t, err)
	require.NotNil(
		t,
		resp.GetBlock(),
		"older block must be stable relative to the as-of tip",
	)
	require.Equal(t, uint32(older.Number), resp.GetBlock().GetBlockNumber())
}

// TestGetStableBlock_AsOfTimestampOutOfDomain verifies that an
// AsOfTimestampUnixMillis above int64 range is rejected as InvalidArgument
// rather than being converted with int64(v), which would silently wrap it
// into a negative timestamp and resolve against a bogus slot.
func TestGetStableBlock_AsOfTimestampOutOfDomain(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	blk := insertPlaceholderBlock(t, db, 10, 10, 0x01)

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	const badAsOfMillis = uint64(math.MaxInt64) + 1
	_, err := client.GetStableBlock(callCtx(t), &midnight.StableBlockRequest{
		BlockHash:               blk.Hash,
		AsOfTimestampUnixMillis: badAsOfMillis,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = client.GetLatestStableBlock(
		callCtx(t),
		&midnight.LatestStableBlockRequest{
			AsOfTimestampUnixMillis: badAsOfMillis,
		},
	)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestGetStableBlock_ReplacedBlockIsNotStable verifies that a stored block
// whose index entry a rollback handed to a replacement block yields an empty
// response, even though it is still found by hash and the tip satisfies the
// stability offset.
func TestGetStableBlock_ReplacedBlockIsNotStable(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	retained := insertPlaceholderBlock(t, db, 10, 10, 0xAA)
	replacement := insertPlaceholderBlock(t, db, 10, 11, 0xCC)
	insertPlaceholderBlock(t, db, 30, 31, 0xBB)

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetStableBlock(
		callCtx(t),
		&midnight.StableBlockRequest{
			BlockHash:       retained.Hash,
			StabilityOffset: 10,
		},
	)
	require.NoError(t, err)
	require.Nil(
		t,
		resp.GetBlock(),
		"block replaced by a rollback must not be returned as stable",
	)

	resp, err = client.GetStableBlock(
		callCtx(t),
		&midnight.StableBlockRequest{
			BlockHash:       replacement.Hash,
			StabilityOffset: 10,
		},
	)
	require.NoError(t, err)
	require.NotNil(t, resp.GetBlock(), "replacement block must be stable")
	require.Equal(t, replacement.Slot, resp.GetBlock().GetSlotNumber())
}

// TestGetStableBlock_EpochBoundaryBlockIsStable verifies that a Byron epoch
// boundary block, which shares its block number with the block before it,
// is returned as stable. Looking the block up by number would find the
// earlier block and reject the boundary block as non-canonical.
func TestGetStableBlock_EpochBoundaryBlockIsStable(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	insertPlaceholderBlock(t, db, 10, 10, 0x01)
	ebb := models.Block{
		ID:     11 + database.BlockInitialIndex,
		Number: 10,
		Slot:   20,
		Hash:   append([]byte{0x02}, make([]byte, 31)...),
		Cbor:   []byte{0x01},
		Type:   1,
	}
	createBlock(t, db, ebb)
	insertPlaceholderBlock(t, db, 30, 40, 0x03)

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	resp, err := client.GetStableBlock(
		callCtx(t),
		&midnight.StableBlockRequest{
			BlockHash:       ebb.Hash,
			StabilityOffset: 10,
		},
	)
	require.NoError(t, err)
	require.NotNil(t, resp.GetBlock(), "epoch boundary block must be stable")
	require.Equal(t, ebb.Slot, resp.GetBlock().GetSlotNumber())
}

// TestGetStableBlock_EpochBoundaryBlockAfterAsOfTip verifies that a Byron
// epoch boundary block after the as-of tip is not stable at offset 0. It
// shares the tip's number, so only its slot shows it did not exist yet.
func TestGetStableBlock_EpochBoundaryBlockAfterAsOfTip(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	insertPlaceholderBlock(t, db, 10, 10, 0x01)
	ebb := models.Block{
		ID:     11 + database.BlockInitialIndex,
		Number: 10,
		Slot:   20,
		Hash:   append([]byte{0x02}, make([]byte, 31)...),
		Cbor:   []byte{0x01},
		Type:   1,
	}
	createBlock(t, db, ebb)
	insertPlaceholderBlock(t, db, 30, 40, 0x03)

	addr := startTestServerWithConfig(
		t,
		server.Config{
			Database:  server.NewDatabase(db),
			SlotTimer: fakeSlotTimer{},
		},
	)
	client := dialClient(t, addr)

	asOfMillis := uint64(time.Unix(fakeGenesisUnix+15, 0).UnixMilli())
	resp, err := client.GetStableBlock(callCtx(t), &midnight.StableBlockRequest{
		BlockHash:               ebb.Hash,
		AsOfTimestampUnixMillis: asOfMillis,
	})
	require.NoError(t, err)
	require.Nil(
		t,
		resp.GetBlock(),
		"boundary block after the as-of tip must not be stable",
	)
}

// replayingDatabase runs replace once, right after the candidate snapshot row
// is read, and before, if set, ahead of the read snapshot, standing in for an
// epoch-boundary rollback and replay that commits around and between the reads
// of one GetEpochCandidates response.
type replayingDatabase struct {
	server.MidnightDatabase
	// before, when set, runs before the read snapshot opens.
	before  func()
	replace func()
}

func (d *replayingDatabase) ReadEpochCandidates(
	ctx context.Context,
	fn func(server.EpochCandidatesReader) error,
) error {
	if d.before != nil {
		d.before()
	}
	return d.MidnightDatabase.ReadEpochCandidates(
		ctx,
		func(r server.EpochCandidatesReader) error {
			return fn(&replayingReader{EpochCandidatesReader: r, replace: d.replace})
		},
	)
}

type replayingReader struct {
	server.EpochCandidatesReader
	replace func()
	once    sync.Once
}

func (r *replayingReader) GetMidnightEpochCandidatesByEpoch(
	epoch uint64,
) (*models.MidnightEpochCandidates, error) {
	snapshot, err := r.EpochCandidatesReader.GetMidnightEpochCandidatesByEpoch(epoch)
	r.once.Do(r.replace)
	return snapshot, err
}

// TestGetEpochCandidates_ReadsOneSnapshot verifies a replay that commits
// between the candidate read and the stake read does not reach the response:
// the stake distribution must come from the same snapshot as the candidates.
func TestGetEpochCandidates_ReadsOneSnapshot(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	blob, err := cbor.Marshal([]candidateEntryCbor{
		{TxHash: []byte{0xAA}, OutputIndex: 0, Datum: []byte("candidate-a")},
	})
	require.NoError(t, err)
	require.NoError(t, midnightWriter(t, db).UpsertEpochCandidates(
		&models.MidnightEpochCandidates{
			Epoch: 7, BlockNumber: 700, CandidatesCbor: blob,
		},
	))
	saveStake := func(stake uint64) error {
		return db.Metadata().SavePoolStakeSnapshots([]*models.PoolStakeSnapshot{{
			Epoch:          7,
			SnapshotType:   models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:    []byte{0x01},
			TotalStake:     types.Uint64(stake),
			DelegatorCount: 1,
			CapturedSlot:   1,
		}}, nil)
	}
	require.NoError(t, saveStake(100))

	var (
		replaceRan bool
		replaceErr error
	)
	addr := startTestServerWithConfig(t, server.Config{
		Database: &replayingDatabase{
			MidnightDatabase: server.NewDatabase(db),
			replace: func() {
				replaceRan = true
				replaceErr = saveStake(999)
			},
		},
		SlotTimer: fakeSlotTimer{},
	})
	resp, err := dialClient(t, addr).GetEpochCandidates(
		callCtx(t),
		&midnight.EpochCandidatesRequest{Epoch: 7},
	)
	require.NoError(t, err)
	require.True(t, replaceRan, "the replay never ran between the reads")
	require.NoError(t, replaceErr)
	committed, err := db.Metadata().GetPoolStakeSnapshotsByEpoch(
		7, models.PoolStakeSnapshotTypeMark, nil,
	)
	require.NoError(t, err)
	require.Len(t, committed, 1)
	require.Equal(t, types.Uint64(999), committed[0].TotalStake,
		"the replay did not commit")
	require.Len(t, resp.GetCandidates(), 1)
	require.Len(t, resp.GetStakeDistribution(), 1)
	require.Equal(
		t,
		uint64(100),
		resp.GetStakeDistribution()[0].GetStake(),
		"stake distribution came from a later snapshot than the candidates",
	)
}
