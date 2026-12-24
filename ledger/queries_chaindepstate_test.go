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

package ledger

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/consensus"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chainDepStateQuery wraps the leaf query the way the wire delivers it, so the
// test exercises the same dispatch path a client reaches.
func chainDepStateQuery(eraID uint) *olocalstatequery.BlockQuery {
	return &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.ShelleyQuery{
			Era:   eraID,
			Query: &olocalstatequery.ShelleyDebugChainDepStateQuery{},
		},
	}
}

// newChainDepStateLedger builds the ledger state these tests query.
//
// Recomputing the evolving and candidate nonces logs through config.Logger and
// takes the randomness-stability window from the Shelley genesis. A real node
// gets both from NewLedgerState, which defaults a nil logger; these tests
// construct LedgerState directly and so have to supply them. era is the
// ledger era a live query is checked against, so it has to be the era of the
// epoch row the fixture seeds at the tip.
func newChainDepStateLedger(
	t *testing.T,
	db *database.Database,
	era eras.EraDesc,
) *LedgerState {
	t.Helper()
	ls := &LedgerState{
		db:         db,
		currentEra: era,
		config: LedgerStateConfig{
			CardanoNodeConfig: newConwayBootstrapStabilityCfg(t),
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	return ls
}

// TestQueryShelleyDebugChainDepState_Dispatches is the regression for the
// cardano-cli debug chain-dep-state failure.
//
// The query was absent from the dispatch table, so it fell through to the
// "unsupported query type" default. That error aborts the LocalStateQuery
// protocol rather than failing one query, so the node drops the connection and
// cardano-cli reports only a closed bearer — which is what `query
// leadership-schedule` hits, since it reads the epoch nonce from this state.
func TestQueryShelleyDebugChainDepState_Dispatches(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err,
		"the query must be handled rather than aborting the protocol")
	require.NotNil(t, result)
}

// TestQueryShelleyDebugChainDepState_DecodesAsPraosState checks the reply
// against the decoder a client actually uses, rather than against our own
// idea of the shape.
//
// cardano-cli decodes this with the node's Haskell decoder, which requires
// `encodeVersion 0` wrapping an 8-element Praos record: last slot, opcert
// counters, then the evolving, candidate, epoch, previous-epoch, lab and
// last-epoch-block nonces in that order. Getting the arity or order wrong
// still produces valid CBOR, so the shape is pinned by decoding it.
func TestQueryShelleyDebugChainDepState_DecodesAsPraosState(t *testing.T) {
	t.Parallel()

	// The ledger state under test reports epoch 0, so the record has to sit
	// there for the query to find it.
	const epochID = 0
	epochNonce := make([]byte, 32)
	for i := range epochNonce {
		epochNonce[i] = 0x11
	}
	evolvingNonce := make([]byte, 32)
	for i := range evolvingNonce {
		evolvingNonce[i] = 0x22
	}
	candidateNonce := make([]byte, 32)
	for i := range candidateNonce {
		candidateNonce[i] = 0x33
	}
	// Left nil, this decoded to the neutral nonce, and so did the
	// previous-epoch and lab fields. Three fields sharing one indistinguishable
	// value cannot pin an ordering: swapping any two of them would still
	// satisfy the assertions. Giving it a distinct value separates the tail of
	// the record from the head.
	lastEpochBlockNonce := make([]byte, 32)
	for i := range lastEpochBlockNonce {
		lastEpochBlockNonce[i] = 0x44
	}

	db := newTestDB(t)
	// The epoch has to span the slot the reply reports, since the nonces are
	// read from whichever epoch contains it.
	require.NoError(t, seedDB(t, db).SetEpoch(
		0,                     // slot
		epochID,               // epoch
		epochNonce,            // nonce
		evolvingNonce,         // evolvingNonce
		candidateNonce,        // candidateNonce
		lastEpochBlockNonce,   // lastEpochBlockNonce
		eras.ConwayEraDesc.Id, // era
		1,                     // slotLength
		1000,                  // lengthInSlots
		nil,                   // txn
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)

	// Results travel wrapped in the single-element MsgResult array.
	arr, ok := result.([]any)
	require.True(t, ok, "expected the []any result wrapper")
	require.Len(t, arr, 1)

	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)

	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded),
		"reply must decode with the client-side ChainDepState decoder")

	assert.Equal(t, olocalstatequery.ChainDepStateProtocolPraos,
		decoded.Protocol, "Conway-era nodes serialise the Praos layout")
	require.NotNil(t, decoded.EpochNonce,
		"epoch nonce is what leadership-schedule reads")
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(epochNonce),
	}, *decoded.EpochNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(evolvingNonce),
	}, decoded.EvolvingNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(candidateNonce),
	}, decoded.CandidateNonce)
	// The last two fields of the record. Both are served from the ledger's
	// last-epoch-block nonce, since dingo keeps no separate value for the last
	// applied block, so they cannot be told apart from each other -- but a
	// swap with any earlier field now shows up.
	require.NotNil(t, decoded.LastEpochBlockNonce)
	require.NotNil(t, decoded.LabNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(lastEpochBlockNonce),
	}, *decoded.LastEpochBlockNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(lastEpochBlockNonce),
	}, *decoded.LabNonce)
	assert.NotNil(t, decoded.OpCertCounters,
		"counters must be a map even when no pool has minted")
}

// TestQueryShelleyDebugChainDepState_TPraosEraUsesTPraosLayout covers a tip in
// a TPraos era.
//
// The two protocols do not merely tag the reply differently, they serialise
// different records: TPraos writes version 1 wrapping a StrictMaybe slot
// and nested protocol, ticked nonce and lab states, where Praos writes a flat
// eight-field array. Emitting the Praos form in a TPraos era hands the client
// a payload whose nesting and arity do not match what the version promises.
//
// dingo supports Shelley through Alonzo, and a node syncing from genesis sits
// in them for a long stretch, serving queries the whole time.
func TestQueryShelleyDebugChainDepState_TPraosEraUsesTPraosLayout(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)

	// Shelley's window is 3k/f = 3*6/0.4 = 45 slots, so with the epoch running
	// [1000, 2000) the candidate freezes at slot 1955.
	const (
		epochStart    uint64 = 1000
		epochLength   uint64 = 1000
		preCutoffSlot uint64 = 1100
		tipSlot       uint64 = 1960
	)

	checkpointEvolving := bytes.Repeat([]byte{0x81}, 32)
	checkpointCandidate := bytes.Repeat([]byte{0x82}, 32)
	preCutoffNonce := bytes.Repeat([]byte{0x83}, 32)
	tipNonce := bytes.Repeat([]byte{0x84}, 32)
	preCutoffHash := bytes.Repeat([]byte{0x85}, 32)
	tipHash := bytes.Repeat([]byte{0x86}, 32)

	poolKeyHash := bytes.Repeat([]byte{0x87}, 28)
	pkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(poolKeyHash))

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				if err := db.BlockCreate(models.Block{
					Slot:     preCutoffSlot,
					Hash:     preCutoffHash,
					PrevHash: bytes.Repeat([]byte{0x88}, 32),
					Cbor:     []byte{0x80},
					Number:   1,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := db.BlockCreate(models.Block{
					Slot:     tipSlot,
					Hash:     tipHash,
					PrevHash: preCutoffHash,
					Cbor:     []byte{0x80},
					Number:   2,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := seedBlockNonce(t, db,
					preCutoffHash, preCutoffSlot, preCutoffNonce, false, txn,
				); err != nil {
					return err
				}
				return seedBlockNonce(
					t,
					db,
					tipHash,
					tipSlot,
					tipNonce,
					false,
					txn,
				)
			}),
	)

	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, bytes.Repeat([]byte{3}, 32), nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, uint(epochLength), nil,
	))

	require.NoError(t, seedDB(t, db).SetEpoch(
		epochStart,                  // slot
		1,                           // epoch
		bytes.Repeat([]byte{4}, 32), // nonce
		checkpointEvolving,          // evolvingNonce
		checkpointCandidate,         // candidateNonce
		bytes.Repeat([]byte{5}, 32), // lastEpochBlockNonce
		eras.ShelleyEraDesc.Id,      // era
		1,                           // slotLength
		uint(epochLength),           // lengthInSlots
		nil,                         // txn
	))
	require.NoError(
		t,
		seedDB(t, db).UpdatePoolOpCertSequence(
			context.Background(),
			pkh,
			3,
			preCutoffSlot,
			nil,
		),
	)
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(tipSlot, tipHash)},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ShelleyEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ShelleyEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, _ := result.([]any)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded),
		"the reply must decode with the client-side decoder")

	assert.Equal(t, olocalstatequery.ChainDepStateProtocolTPraos,
		decoded.Protocol,
		"a Shelley-era tip serialises the TPraos layout")
	require.NotNil(t, decoded.EpochNonce)
	assert.Equal(
		t,
		lcommon.Nonce{
			Type:  lcommon.NonceTypeNonce,
			Value: [32]byte(bytes.Repeat([]byte{4}, 32)),
		},
		*decoded.EpochNonce,
	)
	// The shared decoder names TPraos's previous hash nonce PreviousEpochNonce.
	require.NotNil(t, decoded.PreviousEpochNonce)
	assert.Equal(
		t,
		lcommon.Nonce{
			Type:  lcommon.NonceTypeNonce,
			Value: [32]byte(bytes.Repeat([]byte{5}, 32)),
		},
		*decoded.PreviousEpochNonce,
	)
	require.NotNil(t, decoded.LabNonce)
	assert.Equal(
		t,
		lcommon.Nonce{
			Type:  lcommon.NonceTypeNonce,
			Value: [32]byte(preCutoffHash),
		},
		*decoded.LabNonce,
	)
	assert.Nil(t, decoded.LastEpochBlockNonce)
	var outer []cbor.RawMessage
	_, err = cbor.Decode(encoded, &outer)
	require.NoError(t, err)
	var inner []cbor.RawMessage
	_, err = cbor.Decode(outer[1], &inner)
	require.NoError(t, err)
	var slot []uint64
	_, err = cbor.Decode(inner[0], &slot)
	require.NoError(t, err)
	assert.Equal(t, []uint64{tipSlot}, slot)

	// The fields TPraos does carry still have to be right, and still have to
	// be the tip's rather than the epoch's opening checkpoint.
	require.True(t, decoded.LastSlot.HasSlot)
	assert.Equal(t, tipSlot, decoded.LastSlot.Slot)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(tipNonce),
	}, decoded.EvolvingNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(preCutoffNonce),
	}, decoded.CandidateNonce)
	counter, found := decoded.OpCertCounter(lcommon.NewBlake2b224(poolKeyHash))
	assert.True(t, found, "counters survive into the TPraos record")
	assert.Equal(t, uint64(3), counter)
}

// TestQueryShelleyDebugChainDepState_LayoutFollowsConsensusMode pins the
// layout choice to the consensus mode, for every era this build knows.
//
// The two cases above cover one era each, which is enough to show both layouts
// are reachable but not that the choice between them tracks anything. The era
// list that decides the layout and the one that decides how leader eligibility
// is checked describe the same fact -- which protocol an era runs -- so an era
// that is TPraos for consensus and Praos on the wire is a contradiction, not a
// difference of opinion. Walking the whole era table is what makes a new era
// added to one list and forgotten in the other fail here rather than in the
// field.
func TestQueryShelleyDebugChainDepState_LayoutFollowsConsensusMode(
	t *testing.T,
) {
	t.Parallel()

	for _, era := range eras.ErasWithDijkstra {
		t.Run(era.Name, func(t *testing.T) {
			db := newTestDB(t)
			// A single epoch in this era, spanning the slot the reply
			// reports. The nonces are immaterial here; the version tag is
			// what is under test.
			require.NoError(t, seedDB(t, db).SetEpoch(
				0,      // slot
				0,      // epoch
				nil,    // nonce
				nil,    // evolvingNonce
				nil,    // candidateNonce
				nil,    // lastEpochBlockNonce
				era.Id, // era
				1,      // slotLength
				1000,   // lengthInSlots
				nil,    // txn
			))

			ls := newChainDepStateLedger(t, db, era)

			result, err := ls.Query(
				t.Context(), chainDepStateQuery(era.Id), QueryPoint{},
			)
			if era.Id == eras.ByronEraDesc.Id {
				// Byron has no Shelley-based query to answer, in any layout.
				require.ErrorContains(t, err, "has none")
				return
			}
			require.NoError(t, err)
			arr, ok := result.([]any)
			require.True(t, ok)
			require.Len(t, arr, 1)
			encoded, err := cbor.Encode(arr[0])
			require.NoError(t, err)
			var decoded olocalstatequery.DebugChainDepStateResult
			require.NoError(t, decoded.UnmarshalCBOR(encoded),
				"every era's reply must decode with the client-side decoder")

			want := olocalstatequery.ChainDepStateProtocolPraos
			if consensusModeForEraID(era.Id) ==
				consensus.ConsensusModeTPraos {
				want = olocalstatequery.ChainDepStateProtocolTPraos
			}
			assert.Equal(t, want, decoded.Protocol,
				"the serialised layout must name the protocol the era's "+
					"leader election is checked under")
		})
	}
}

// TestQueryShelleyDebugChainDepState_NoncesTrackTipNotEpochCheckpoint covers
// the evolving and candidate nonces mid-epoch.
//
// The epoch row's copies are checkpoints: they hold what the two nonces were
// when the epoch opened, and nothing rewrites them as blocks land. Both move
// with every block -- the evolving nonce folds in each block's VRF output, and
// the candidate tracks it until the randomness-stabilisation cutoff, then
// freezes. Serving the row's values therefore describes the chain as it stood
// at the boundary, not at the tip the reply reports.
//
// The fixture separates all three: the epoch opens with one pair of values, a
// block before the cutoff moves them to a second, and a block after the cutoff
// moves the evolving nonce alone to a third. A reply built from the checkpoint
// shows neither of the later two, and one that ignores the cutoff reports the
// tip's nonce as the candidate.
func TestQueryShelleyDebugChainDepState_NoncesTrackTipNotEpochCheckpoint(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)

	// Conway's window is 4k/f = 4*6/0.4 = 60 slots, so with the epoch running
	// [1000, 2000) the candidate freezes at slot 1940.
	const (
		epochStart    uint64 = 1000
		epochLength   uint64 = 1000
		preCutoffSlot uint64 = 1100
		tipSlot       uint64 = 1950
	)

	checkpointEvolving := bytes.Repeat([]byte{0x71}, 32)
	checkpointCandidate := bytes.Repeat([]byte{0x72}, 32)
	preCutoffNonce := bytes.Repeat([]byte{0x73}, 32)
	tipNonce := bytes.Repeat([]byte{0x74}, 32)

	preCutoffHash := bytes.Repeat([]byte{0x75}, 32)
	tipHash := bytes.Repeat([]byte{0x76}, 32)

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				if err := db.BlockCreate(models.Block{
					Slot:     preCutoffSlot,
					Hash:     preCutoffHash,
					PrevHash: bytes.Repeat([]byte{0x77}, 32),
					Cbor:     []byte{0x80},
					Number:   1,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := db.BlockCreate(models.Block{
					Slot:     tipSlot,
					Hash:     tipHash,
					PrevHash: preCutoffHash,
					Cbor:     []byte{0x80},
					Number:   2,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				// The evolving nonce as of each block, which is what the ledger
				// records per block and what consensus folds forward.
				if err := seedBlockNonce(t, db,
					preCutoffHash, preCutoffSlot, preCutoffNonce, false, txn,
				); err != nil {
					return err
				}
				return seedBlockNonce(t, db,
					tipHash, tipSlot, tipNonce, false, txn,
				)
			}),
	)

	require.NoError(t, seedDB(t, db).SetEpoch(
		epochStart,                  // slot
		1,                           // epoch
		bytes.Repeat([]byte{2}, 32), // nonce
		checkpointEvolving,          // evolvingNonce
		checkpointCandidate,         // candidateNonce
		bytes.Repeat([]byte{3}, 32), // lastEpochBlockNonce
		eras.ConwayEraDesc.Id,       // era
		1,                           // slotLength
		uint(epochLength),           // lengthInSlots
		nil,                         // txn
	))
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(tipSlot, tipHash)},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, _ := result.([]any)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(tipNonce),
	}, decoded.EvolvingNonce,
		"the evolving nonce is the tip's, not the value the epoch opened with")
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(preCutoffNonce),
	}, decoded.CandidateNonce,
		"the candidate froze at the cutoff, so it is the last pre-cutoff "+
			"block's nonce -- neither the checkpoint nor the tip's")
}

// TestQueryShelleyDebugChainDepState_NoncesStopAtTipNotAtStoredBlocks covers
// the case the sibling test above cannot: a tip that sits BEFORE the
// candidate-freeze cutoff, with blocks stored past it.
//
// The reply describes the chain at the acquired tip, but both nonce lookups
// address the blob store, and the blob store is not bounded by the tip. A
// rollback leaves the abandoned blocks in place until they are overwritten,
// and a stored fork holds blocks at higher slots that the chain never adopted.
// Either way blocks exist above the tip, and either lookup reaching one of them
// reports a nonce for a block this reply does not claim to have applied.
//
// Two separate bounds are what keep that from happening, and each fails
// differently:
//
//   - The evolving nonce takes the last block of the FOLD, not of the epoch.
//     Bounding it at the epoch's end instead would return the stored block
//     above the tip.
//   - The candidate takes min(cutoff, fold end). Before the cutoff the
//     candidate has not frozen and still tracks the evolving nonce, so
//     bounding it at the cutoff alone would likewise reach past the tip.
//
// The fixture puts the tip at 1200 and a further block at 1300, both below the
// 1940 cutoff, so a lookup that ignores either bound lands on slot 1300 and
// both nonces name a block the tip precedes.
func TestQueryShelleyDebugChainDepState_NoncesStopAtTipNotAtStoredBlocks(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)

	// Conway's window is 4k/f = 4*6/0.4 = 60 slots, so with the epoch running
	// [1000, 2000) the candidate freezes at slot 1940 -- past every block here.
	const (
		epochStart  uint64 = 1000
		epochLength uint64 = 1000
		earlySlot   uint64 = 1100
		tipSlot     uint64 = 1200
		beyondSlot  uint64 = 1300
	)

	checkpointEvolving := bytes.Repeat([]byte{0x51}, 32)
	checkpointCandidate := bytes.Repeat([]byte{0x52}, 32)
	earlyNonce := bytes.Repeat([]byte{0x53}, 32)
	tipNonce := bytes.Repeat([]byte{0x54}, 32)
	// The nonce no bound may let through. It is given a stored row like the
	// others so that a lookup overshooting the tip returns this value rather
	// than reporting a missing row -- the assertion then names the real fault
	// instead of a fallback to the CBOR path these placeholder bodies cannot
	// satisfy.
	beyondNonce := bytes.Repeat([]byte{0x55}, 32)

	earlyHash := bytes.Repeat([]byte{0x56}, 32)
	tipHash := bytes.Repeat([]byte{0x57}, 32)
	beyondHash := bytes.Repeat([]byte{0x58}, 32)

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				for _, blk := range []struct {
					slot     uint64
					hash     []byte
					prevHash []byte
					number   uint64
					nonce    []byte
				}{
					{earlySlot, earlyHash, bytes.Repeat([]byte{0x59}, 32), 1, earlyNonce},
					{tipSlot, tipHash, earlyHash, 2, tipNonce},
					{beyondSlot, beyondHash, tipHash, 3, beyondNonce},
				} {
					if err := db.BlockCreate(models.Block{
						Slot:     blk.slot,
						Hash:     blk.hash,
						PrevHash: blk.prevHash,
						Cbor:     []byte{0x80},
						Number:   blk.number,
						Type:     conway.BlockTypeConway,
					}, txn); err != nil {
						return err
					}
					if err := seedBlockNonce(t, db,
						blk.hash, blk.slot, blk.nonce, false, txn,
					); err != nil {
						return err
					}
				}
				return nil
			}),
	)

	require.NoError(t, seedDB(t, db).SetEpoch(
		epochStart,                  // slot
		1,                           // epoch
		bytes.Repeat([]byte{2}, 32), // nonce
		checkpointEvolving,          // evolvingNonce
		checkpointCandidate,         // candidateNonce
		bytes.Repeat([]byte{3}, 32), // lastEpochBlockNonce
		eras.ConwayEraDesc.Id,       // era
		1,                           // slotLength
		uint(epochLength),           // lengthInSlots
		nil,                         // txn
	))
	// The tip stops short of the stored block above it, which is what a node
	// that rolled back or holds a losing fork looks like.
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(tipSlot, tipHash)},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, _ := result.([]any)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(tipNonce),
	}, decoded.EvolvingNonce,
		"the fold ends at the tip, so the evolving nonce is the tip's -- the "+
			"block stored above it was never applied on this chain")
	// Before the cutoff the candidate has not frozen, so it equals the
	// evolving nonce. That it is the TIP's and not slot 1300's is the whole
	// point: the candidate's bound is the earlier of the cutoff and the fold's
	// end, and here the fold's end is what binds.
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(tipNonce),
	}, decoded.CandidateNonce,
		"the candidate still tracks the evolving nonce this far before the "+
			"cutoff, so it too stops at the tip rather than at the cutoff")
}

// TestQueryShelleyDebugChainDepState_LabNonceTracksTipParent covers the lab
// nonce, which is the only field of the record that moves with every block
// rather than only at an epoch boundary.
//
// In Praos the lab is prevHashToNonce(block.prevHash) for the last block
// applied -- the PARENT hash of the tip, a deliberate one-block lag (see
// epochLabNonce). The last-epoch-block nonce is the value that lag
// had reached when the epoch opened. The two are equal only until the first
// block of the epoch lands; after that, reporting the carried value in the lab
// field is a stale answer for a field the chain has already moved on from.
func TestQueryShelleyDebugChainDepState_LabNonceTracksTipParent(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	carriedLab := bytes.Repeat([]byte{0x31}, 32)
	grandparentHash := bytes.Repeat([]byte{0x32}, 32)
	parentHash := bytes.Repeat([]byte{0x33}, 32)
	tipHash := bytes.Repeat([]byte{0x34}, 32)

	// Two blocks inside the epoch, so the tip's parent is a block of this
	// epoch rather than the carried value by coincidence.
	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				if err := db.BlockCreate(models.Block{
					Slot:     1100,
					Hash:     parentHash,
					PrevHash: grandparentHash,
					Cbor:     []byte{0x80},
					Number:   1,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := db.BlockCreate(models.Block{
					Slot:     1200,
					Hash:     tipHash,
					PrevHash: parentHash,
					Cbor:     []byte{0x80},
					Number:   2,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				// A synced node records each block's evolving nonce as it applies it.
				// Without the rows the nonce fold falls back to re-decoding block
				// CBOR, which these placeholder bodies cannot satisfy.
				if err := seedBlockNonce(t, db,
					parentHash, 1100, bytes.Repeat([]byte{0x35}, 32), false, txn,
				); err != nil {
					return err
				}
				return seedBlockNonce(t, db,
					tipHash, 1200, bytes.Repeat([]byte{0x36}, 32), false, txn,
				)
			}),
	)
	require.NoError(t, seedDB(t, db).SetEpoch(
		1000,                  // slot
		1,                     // epoch
		nil,                   // nonce
		nil,                   // evolvingNonce
		nil,                   // candidateNonce
		carriedLab,            // lastEpochBlockNonce
		eras.ConwayEraDesc.Id, // era
		1,                     // slotLength
		1000,                  // lengthInSlots
		nil,                   // txn
	))
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(1200, tipHash)},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, ok := result.([]any)
	require.True(t, ok)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	require.NotNil(t, decoded.LabNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(parentHash),
	}, *decoded.LabNonce,
		"the lab is the tip's parent hash, not the epoch's carried value")
	require.NotNil(t, decoded.LastEpochBlockNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(carriedLab),
	}, *decoded.LastEpochBlockNonce,
		"the carried value stays in its own field")
}

// TestQueryShelleyDebugChainDepState_LabNonceWithoutHashIndex covers a tip
// whose block is stored but has no entry in the block hash index.
//
// The index has only been populated for newer blocks, and a lookup that misses
// it reports ErrBlockNotFound rather than scanning -- a deliberate trade, since
// the scan was a top CPU consumer during catch-up. Blocks predating the index
// need an offline backfill, so a database carrying them answers "no such block"
// for a block it holds. A node restarted on such a database has precisely one
// of them as its tip.
//
// Taking that answer at face value would quietly fall back to the epoch's
// carried value and report a stale lab. The tip's slot and hash together
// address the block directly, so the index is not needed to find it.
func TestQueryShelleyDebugChainDepState_LabNonceWithoutHashIndex(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	carriedLab := bytes.Repeat([]byte{0x51}, 32)
	parentHash := bytes.Repeat([]byte{0x52}, 32)
	tipHash := bytes.Repeat([]byte{0x53}, 32)

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				if err := db.BlockCreate(models.Block{
					Slot:     1200,
					Hash:     tipHash,
					PrevHash: parentHash,
					Cbor:     []byte{0x80},
					Number:   1,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				return seedBlockNonce(t, db,
					tipHash, 1200, bytes.Repeat([]byte{0x37}, 32), false, txn,
				)
			}),
	)
	// Drop the hash-index entry, leaving the block blob in place: the state a
	// block written before the index existed is in.
	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				return db.Blob().Delete(
					txn.Blob(), dbtypes.BlockHashIndexKey(tipHash),
				)
			}),
	)
	// The block must still be unreachable by hash, or the test proves nothing.
	require.NoError(
		t,
		db.Transaction(context.Background(), false).
			Do(func(txn *database.Txn) error {
				_, err := database.BlockByHashTxn(txn, tipHash)
				require.ErrorIs(t, err, models.ErrBlockNotFound,
					"fixture must reproduce the index miss")
				return nil
			}),
	)

	require.NoError(t, seedDB(t, db).SetEpoch(
		1000, 1, nil, nil, nil, carriedLab, eras.ConwayEraDesc.Id, 1, 1000, nil,
	))
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(1200, tipHash)},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, _ := result.([]any)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	require.NotNil(t, decoded.LabNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(parentHash),
	}, *decoded.LabNonce,
		"a block missing only from the hash index is still the tip we hold")
}

// TestQueryShelleyDebugChainDepState_LabNonceCarriesWithoutBlocks covers the
// other half of the lab: a chain with no block to take a parent hash from.
//
// Consensus only moves the lab when a block is applied, so before the first
// one it holds whatever the epoch opened with.
func TestQueryShelleyDebugChainDepState_LabNonceCarriesWithoutBlocks(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	carriedLab := bytes.Repeat([]byte{0x41}, 32)
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nil, nil, nil, carriedLab, eras.ConwayEraDesc.Id, 1, 1000, nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, _ := result.([]any)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	require.NotNil(t, decoded.LabNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(carriedLab),
	}, *decoded.LabNonce,
		"with no block applied the lab is the value the epoch opened with")
}

// TestQueryShelleyDebugChainDepState_LabNonceTipBlockUnavailable covers a tip
// naming a block the node does not hold the body of, which is where a
// Mithril-bootstrapped node starts.
//
// There is no parent hash to derive a lab from, and the query must not fail:
// an error here aborts the LocalStateQuery protocol and drops the connection,
// which is the failure this whole handler exists to remove. Carrying the
// epoch's value is wrong by at most one block.
func TestQueryShelleyDebugChainDepState_LabNonceTipBlockUnavailable(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	carriedLab := bytes.Repeat([]byte{0x61}, 32)
	absentTip := bytes.Repeat([]byte{0x62}, 32)

	require.NoError(t, seedDB(t, db).SetEpoch(
		1000, 1, nil, nil, nil, carriedLab, eras.ConwayEraDesc.Id, 1, 1000, nil,
	))
	// A well-formed tip hash with no block stored under it.
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(1200, absentTip)},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err,
		"an unreadable tip block must not abort the protocol")
	arr, _ := result.([]any)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	require.NotNil(t, decoded.LabNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(carriedLab),
	}, *decoded.LabNonce)
}

// TestQueryShelleyDebugChainDepState_ReportsPreviousEpochNonce covers the
// previous-epoch nonce, which the epoch-0 cases above cannot reach: epoch 0 has
// no predecessor, so that field stays neutral there and the branch that fills
// it never runs.
//
// It sits between the epoch and lab nonces in the record, so a value landing in
// the wrong slot is a reordering the earlier tests cannot see -- every field
// around it there decodes to a value that is either neutral or shared with its
// neighbour.
func TestQueryShelleyDebugChainDepState_ReportsPreviousEpochNonce(
	t *testing.T,
) {
	t.Parallel()

	previousNonce := make([]byte, 32)
	for i := range previousNonce {
		previousNonce[i] = 0x55
	}
	currentNonce := make([]byte, 32)
	for i := range currentNonce {
		currentNonce[i] = 0x66
	}

	db := newTestDB(t)
	// Epoch 0's nonce is what the reply must carry as the previous-epoch
	// nonce once the chain has moved on to epoch 1.
	require.NoError(t, seedDB(t, db).SetEpoch(
		0,                     // slot
		0,                     // epoch
		previousNonce,         // nonce
		nil,                   // evolvingNonce
		nil,                   // candidateNonce
		nil,                   // lastEpochBlockNonce
		eras.ConwayEraDesc.Id, // era
		1,                     // slotLength
		1000,                  // lengthInSlots
		nil,                   // txn
	))
	require.NoError(t, seedDB(t, db).SetEpoch(
		1000,                  // slot
		1,                     // epoch
		currentNonce,          // nonce
		nil,                   // evolvingNonce
		nil,                   // candidateNonce
		nil,                   // lastEpochBlockNonce
		eras.ConwayEraDesc.Id, // era
		1,                     // slotLength
		1000,                  // lengthInSlots
		nil,                   // txn
	))
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(1500, []byte("tip"))},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, ok := result.([]any)
	require.True(t, ok)
	require.Len(t, arr, 1)

	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	require.NotNil(t, decoded.EpochNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(currentNonce),
	}, *decoded.EpochNonce, "the epoch nonce is the current epoch's")
	require.NotNil(t, decoded.PreviousEpochNonce,
		"an epoch with a predecessor must carry its nonce")
	assert.Equal(
		t,
		lcommon.Nonce{
			Type:  lcommon.NonceTypeNonce,
			Value: [32]byte(previousNonce),
		},
		*decoded.PreviousEpochNonce,
		"the previous-epoch nonce is the preceding epoch's, not the current one's",
	)
}

// TestQueryShelleyDebugChainDepState_PreviousEpochNonceAcrossSparseRows covers
// a current epoch whose numeric predecessor has no row because an empty-epoch
// jump skipped it: the previous-epoch nonce is the nearest earlier row's.
func TestQueryShelleyDebugChainDepState_PreviousEpochNonceAcrossSparseRows(
	t *testing.T,
) {
	t.Parallel()

	previousNonce := bytes.Repeat([]byte{0x55}, 32)
	currentNonce := bytes.Repeat([]byte{0x66}, 32)

	db := newTestDB(t)
	for _, row := range []struct {
		slot, epoch uint64
		nonce       []byte
	}{{0, 0, previousNonce}, {5000, 5, currentNonce}} {
		require.NoError(t, seedDB(t, db).SetEpoch(
			row.slot, row.epoch, row.nonce, nil, nil, nil, testQueryEra, 1, 1000, nil,
		),
		)
	}
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(5500, []byte("tip"))},
		nil,
	))

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)
	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, ok := result.([]any)
	require.True(t, ok)
	require.Len(t, arr, 1)

	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))
	require.NotNil(t, decoded.PreviousEpochNonce)
	assert.Equal(t, lcommon.Nonce{
		Type:  lcommon.NonceTypeNonce,
		Value: [32]byte(previousNonce),
	}, *decoded.PreviousEpochNonce)
}

// TestQueryShelleyDebugChainDepState_ReportsOpCertCounters covers the other
// half of the reply: the operational-certificate counters the chain has
// accepted, keyed by each pool's cold-key hash.
func TestQueryShelleyDebugChainDepState_ReportsOpCertCounters(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	poolKeyHash := make([]byte, 28)
	for i := range poolKeyHash {
		poolKeyHash[i] = 0xAB
	}
	// Active-pool lookup is relative to the tip, so a fresh database with no
	// tip reports no pools at all.
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("tip"))},
		nil,
	))
	// The lookup resolves the tip slot to an epoch, so that epoch has to span
	// it.
	require.NoError(t, seedDB(t, db).SetEpoch(
		0,                     // slot
		0,                     // epoch
		nil,                   // nonce
		nil,                   // evolvingNonce
		nil,                   // candidateNonce
		nil,                   // lastEpochBlockNonce
		eras.ConwayEraDesc.Id, // era
		1,                     // slotLength
		1000,                  // lengthInSlots
		nil,
	))

	pkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(poolKeyHash))
	require.NoError(t, fxImportPool(t, db, t.Context(), nil, &models.Pool{
		PoolKeyHash: pkh.Bytes(),
		VrfKeyHash:  make([]byte, 32),
	}, &models.PoolRegistration{
		PoolKeyHash: pkh.Bytes(),
		VrfKeyHash:  make([]byte, 32),
		AddedSlot:   1,
		Pledge:      dbtypes.Uint64(1),
		Cost:        dbtypes.Uint64(1),
	}))
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(context.Background(), pkh, 5, 1, nil),
	)

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, ok := result.([]any)
	require.True(t, ok)
	require.Len(t, arr, 1)

	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	counter, found := decoded.OpCertCounter(
		lcommon.NewBlake2b224(poolKeyHash),
	)
	assert.True(t, found, "a pool that minted must have a counter")
	assert.Equal(t, uint64(5), counter)
}

// TestQueryShelleyDebugChainDepState_CountersOutliveRegistration covers a pool
// that minted blocks but is not in the active set.
//
// The counters are the chain's record of the highest operational-certificate
// issue number it has accepted, and that record does not expire when a pool
// leaves the active set: the chain still holds it, and the node still enforces
// it against any block claiming that cold key. Deriving the counters from the
// currently registered pools instead would drop a retired pool's entry, so a
// caller reading this reply would be told the chain has accepted nothing for a
// cold key it would in fact reject a replayed certificate for.
func TestQueryShelleyDebugChainDepState_CountersOutliveRegistration(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("tip"))},
		nil,
	))
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nil, nil, nil, nil, testQueryEra, 1, 1000, nil,
	))

	// A cold key the chain has accepted a certificate for, with no pool row
	// backing it -- the state a pool reaches once its registration is gone.
	gone := make([]byte, 28)
	for i := range gone {
		gone[i] = 0xC0
	}
	gonePkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(gone))
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(context.Background(), gonePkh, 7, 1, nil),
	)

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, ok := result.([]any)
	require.True(t, ok)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	counter, found := decoded.OpCertCounter(lcommon.NewBlake2b224(gone))
	require.True(t, found,
		"the chain's accepted counter survives the pool leaving the active set")
	assert.Equal(t, uint64(7), counter)
}

// TestQueryShelleyDebugChainDepState_HighestCounterPerPool covers a pool that
// has minted under several operational certificates.
//
// The chain accepts a certificate only if its issue number is at least the
// highest already accepted, so the reply has to carry that highest number
// rather than whichever row happens to come back first.
func TestQueryShelleyDebugChainDepState_HighestCounterPerPool(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("tip"))},
		nil,
	))
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nil, nil, nil, nil, testQueryEra, 1, 1000, nil,
	))

	poolKeyHash := make([]byte, 28)
	for i := range poolKeyHash {
		poolKeyHash[i] = 0x5A
	}
	pkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(poolKeyHash))
	// Rotated certificates, recorded newest-slot-last so a query returning the
	// last row rather than the maximum would still pass; the middle rotation is
	// the highest, so ordering by slot cannot stand in for the maximum.
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(context.Background(), pkh, 2, 10, nil),
	)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(context.Background(), pkh, 9, 20, nil),
	)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(context.Background(), pkh, 4, 30, nil),
	)

	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	result, err := ls.Query(
		t.Context(),
		chainDepStateQuery(eras.ConwayEraDesc.Id),
		QueryPoint{},
	)
	require.NoError(t, err)
	arr, _ := result.([]any)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var decoded olocalstatequery.DebugChainDepStateResult
	require.NoError(t, decoded.UnmarshalCBOR(encoded))

	counter, found := decoded.OpCertCounter(
		lcommon.NewBlake2b224(poolKeyHash),
	)
	require.True(t, found)
	assert.Equal(t, uint64(9), counter,
		"the counter is the highest accepted, not the most recent")
}

// TestQueryShelleyDebugChainDepState_PinnedPointAnswersAtThatPoint pins the
// query to a block in the epoch before the tip's. Every field must describe
// that block: its slot, its epoch's nonces, the nonces folded up to it, its
// parent as the lab, and only the op-cert counters observed by then.
func TestQueryShelleyDebugChainDepState_PinnedPointAnswersAtThatPoint(
	t *testing.T,
) {
	t.Parallel()

	db := fxOpenDB(t)
	const (
		pinnedSlot uint64 = 1100
		lateSlot   uint64 = 1950
		tipSlot    uint64 = 2100
	)
	parentOfPinned := bytes.Repeat([]byte{0x77}, 32)
	pinnedHash := bytes.Repeat([]byte{0x81}, 32)
	lateHash := bytes.Repeat([]byte{0x82}, 32)
	tipHash := bytes.Repeat([]byte{0x83}, 32)
	pinnedNonce := bytes.Repeat([]byte{0x84}, 32)
	firstEpochNonce := bytes.Repeat([]byte{0x02}, 32)
	secondEpochNonce := bytes.Repeat([]byte{0x05}, 32)

	require.NoError(
		t,
		db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
			for _, b := range []struct {
				slot         uint64
				hash, parent []byte
				nonce        []byte
				number       uint64
			}{
				{pinnedSlot, pinnedHash, parentOfPinned, pinnedNonce, 1},
				{lateSlot, lateHash, pinnedHash, bytes.Repeat([]byte{0x85}, 32), 2},
				{tipSlot, tipHash, lateHash, bytes.Repeat([]byte{0x86}, 32), 3},
			} {
				if err := db.BlockCreate(models.Block{
					Slot:     b.slot,
					Hash:     b.hash,
					PrevHash: b.parent,
					Cbor:     []byte{0x80},
					Number:   b.number,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := seedBlockNonce(t, db,
					b.hash, b.slot, b.nonce, false, txn,
				); err != nil {
					return err
				}
			}
			return nil
		}),
	)
	for _, e := range []struct {
		start, id uint64
		nonce     []byte
	}{
		{1000, 1, firstEpochNonce},
		{2000, 2, secondEpochNonce},
	} {
		require.NoError(t, seedDB(t, db).SetEpoch(
			e.start,
			e.id,
			e.nonce,
			bytes.Repeat([]byte{0x71}, 32),
			bytes.Repeat([]byte{0x72}, 32),
			bytes.Repeat([]byte{0x03}, 32),
			eras.ConwayEraDesc.Id,
			1,
			1000,
			nil,
		))
	}
	early := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0x91}, 28)),
	)
	late := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0x92}, 28)),
	)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(t.Context(), early, 1, pinnedSlot, nil),
	)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(t.Context(), late, 5, lateSlot, nil),
	)
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).UpdatePoolOpCertSequence(t.Context(), early, 2, tipSlot, nil),
	)
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(tipSlot, tipHash)},
		nil,
	))
	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	decode := func(at QueryPoint) olocalstatequery.DebugChainDepStateResult {
		t.Helper()
		result, err := ls.Query(
			t.Context(),
			chainDepStateQuery(eras.ConwayEraDesc.Id),
			at,
		)
		require.NoError(t, err)
		arr, ok := result.([]any)
		require.True(t, ok)
		encoded, err := cbor.Encode(arr[0])
		require.NoError(t, err)
		var decoded olocalstatequery.DebugChainDepStateResult
		require.NoError(t, decoded.UnmarshalCBOR(encoded))
		return decoded
	}
	nonce := func(b []byte) lcommon.Nonce {
		return lcommon.Nonce{Type: lcommon.NonceTypeNonce, Value: [32]byte(b)}
	}

	pinned := decode(QueryPoint{Slot: pinnedSlot, Hash: pinnedHash})
	assert.Equal(t, pinnedSlot, pinned.LastSlot.Slot)
	assert.Equal(t, new(nonce(firstEpochNonce)), pinned.EpochNonce)
	assert.Equal(t, nonce(pinnedNonce), pinned.EvolvingNonce)
	assert.Equal(t, nonce(pinnedNonce), pinned.CandidateNonce,
		"before the freeze cutoff the candidate tracks the evolving nonce")
	assert.Equal(t, new(nonce(parentOfPinned)), pinned.LabNonce)
	assert.Equal(t, map[lcommon.Blake2b224]uint64{
		lcommon.Blake2b224(early): 1,
	}, pinned.OpCertCounters)

	tip := decode(QueryPoint{})
	assert.Equal(t, tipSlot, tip.LastSlot.Slot)
	assert.Equal(t, nonce(bytes.Repeat([]byte{0x86}, 32)), tip.EvolvingNonce,
		"the evolving nonce is the tip block's")
	assert.Equal(t, nonce(bytes.Repeat([]byte{0x86}, 32)), tip.CandidateNonce,
		"before the freeze cutoff the candidate tracks the evolving nonce")
	assert.Equal(t, new(nonce(secondEpochNonce)), tip.EpochNonce)
	assert.Equal(t, new(nonce(firstEpochNonce)), tip.PreviousEpochNonce)
	assert.Equal(t, new(nonce(lateHash)), tip.LabNonce)
	assert.Equal(t, map[lcommon.Blake2b224]uint64{
		lcommon.Blake2b224(early): 2,
		lcommon.Blake2b224(late):  5,
	}, tip.OpCertCounters)
}

// TestQueryShelleyDebugChainDepState_NoncesIgnoreAbandonedSibling covers a
// block a rollback abandoned at the acquired block's own slot. It stays in the
// blob store with no nonce row, and its key sorts above the acquired block's,
// so a lookup by slot alone finds it first. The nonces must come from the
// acquired block itself.
func TestQueryShelleyDebugChainDepState_NoncesIgnoreAbandonedSibling(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	const (
		parentSlot uint64 = 1100
		pinnedSlot uint64 = 1200
	)
	parentHash := bytes.Repeat([]byte{0x91}, 32)
	pinnedHash := bytes.Repeat([]byte{0x92}, 32)
	abandonedHash := bytes.Repeat([]byte{0xfe}, 32)
	pinnedNonce := bytes.Repeat([]byte{0x93}, 32)
	require.NoError(
		t,
		db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
			for _, b := range []struct {
				slot         uint64
				hash, parent []byte
				number       uint64
			}{
				// The abandoned block is stored first, as it is when a fork
				// switch replaces it, so the slot index names the adopted one.
				{parentSlot, parentHash, bytes.Repeat([]byte{0x90}, 32), 1},
				{pinnedSlot, abandonedHash, parentHash, 2},
				{pinnedSlot, pinnedHash, parentHash, 2},
			} {
				if err := db.BlockCreate(models.Block{
					Slot:     b.slot,
					Hash:     b.hash,
					PrevHash: b.parent,
					Cbor:     []byte{0x80},
					Number:   b.number,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
			}
			if err := seedBlockNonce(t, db,
				parentHash, parentSlot, bytes.Repeat([]byte{0x94}, 32), false, txn,
			); err != nil {
				return err
			}
			return seedBlockNonce(
				t,
				db,
				pinnedHash,
				pinnedSlot,
				pinnedNonce,
				false,
				txn,
			)
		}),
	)
	require.NoError(t, seedDB(t, db).SetEpoch(
		1000, 1, bytes.Repeat([]byte{0x02}, 32),
		bytes.Repeat([]byte{0x71}, 32), bytes.Repeat([]byte{0x72}, 32),
		bytes.Repeat([]byte{0x03}, 32), eras.ConwayEraDesc.Id, 1, 1000, nil,
	))
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(pinnedSlot, pinnedHash)},
		nil,
	))
	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	for _, at := range []QueryPoint{{}, {Slot: pinnedSlot, Hash: pinnedHash}} {
		result, err := ls.Query(
			t.Context(),
			chainDepStateQuery(eras.ConwayEraDesc.Id),
			at,
		)
		require.NoError(t, err, "pinned=%v", at.pinned())
		arr, ok := result.([]any)
		require.True(t, ok)
		encoded, err := cbor.Encode(arr[0])
		require.NoError(t, err)
		var decoded olocalstatequery.DebugChainDepStateResult
		require.NoError(t, decoded.UnmarshalCBOR(encoded))
		want := lcommon.Nonce{
			Type:  lcommon.NonceTypeNonce,
			Value: [32]byte(pinnedNonce),
		}
		assert.Equal(t, want, decoded.EvolvingNonce, "pinned=%v", at.pinned())
		assert.Equal(t, want, decoded.CandidateNonce, "pinned=%v", at.pinned())
	}
}

// TestQueryShelleyDebugChainDepState_CandidateIgnoresAbandonedPreCutoffBlock
// acquires a block past the candidate's freeze cutoff while the blob store
// still holds an abandoned block between the cutoff and that block's last
// pre-cutoff ancestor. A lookup by slot names the abandoned block, whose nonce
// row rollback removed, and the fallback then folds every stored block in the
// range, the abandoned one included. The candidate must come from the
// acquired block's own ancestor.
func TestQueryShelleyDebugChainDepState_CandidateIgnoresAbandonedPreCutoffBlock(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	// Conway's window is 4k/f = 60, so the epoch [1000, 2000) freezes its
	// candidate at 1940: the acquired block is past it, the others before it.
	const (
		parentSlot    uint64 = 1100
		ancestorSlot  uint64 = 1900
		abandonedSlot uint64 = 1920
		pinnedSlot    uint64 = 1950
	)
	parentHash := bytes.Repeat([]byte{0xa1}, 32)
	ancestorHash := bytes.Repeat([]byte{0xa2}, 32)
	abandonedHash := bytes.Repeat([]byte{0xa3}, 32)
	pinnedHash := bytes.Repeat([]byte{0xa4}, 32)
	ancestorNonce := bytes.Repeat([]byte{0xb2}, 32)
	pinnedNonce := bytes.Repeat([]byte{0xb4}, 32)
	require.NoError(
		t,
		db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
			for _, b := range []struct {
				slot         uint64
				hash, parent []byte
				number       uint64
			}{
				{parentSlot, parentHash, bytes.Repeat([]byte{0xa0}, 32), 1},
				{ancestorSlot, ancestorHash, parentHash, 2},
				{abandonedSlot, abandonedHash, parentHash, 2},
				{pinnedSlot, pinnedHash, ancestorHash, 3},
			} {
				// The bodies are unreadable, so folding any of them is an error.
				if err := db.BlockCreate(models.Block{
					Slot:     b.slot,
					Hash:     b.hash,
					PrevHash: b.parent,
					Cbor:     []byte{0x80},
					Number:   b.number,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
			}
			for _, n := range []struct {
				slot        uint64
				hash, nonce []byte
			}{
				{parentSlot, parentHash, bytes.Repeat([]byte{0xb1}, 32)},
				{ancestorSlot, ancestorHash, ancestorNonce},
				{pinnedSlot, pinnedHash, pinnedNonce},
			} {
				if err := seedBlockNonce(t, db, n.hash, n.slot, n.nonce, false, txn); err != nil {
					return err
				}
			}
			return nil
		}),
	)
	require.NoError(t, seedDB(t, db).SetEpoch(
		1000, 1, bytes.Repeat([]byte{0x02}, 32),
		bytes.Repeat([]byte{0x71}, 32), bytes.Repeat([]byte{0x72}, 32),
		bytes.Repeat([]byte{0x03}, 32), eras.ConwayEraDesc.Id, 1, 1000, nil,
	))
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: ocommon.NewPoint(pinnedSlot, pinnedHash)},
		nil,
	))
	ls := newChainDepStateLedger(t, db, eras.ConwayEraDesc)

	for _, at := range []QueryPoint{{}, {Slot: pinnedSlot, Hash: pinnedHash}} {
		result, err := ls.Query(
			t.Context(),
			chainDepStateQuery(eras.ConwayEraDesc.Id),
			at,
		)
		require.NoError(t, err, "pinned=%v", at.pinned())
		arr, ok := result.([]any)
		require.True(t, ok)
		encoded, err := cbor.Encode(arr[0])
		require.NoError(t, err)
		var decoded olocalstatequery.DebugChainDepStateResult
		require.NoError(t, decoded.UnmarshalCBOR(encoded))
		assert.Equal(t, lcommon.Nonce{
			Type:  lcommon.NonceTypeNonce,
			Value: [32]byte(pinnedNonce),
		}, decoded.EvolvingNonce, "pinned=%v", at.pinned())
		assert.Equal(t, lcommon.Nonce{
			Type:  lcommon.NonceTypeNonce,
			Value: [32]byte(ancestorNonce),
		}, decoded.CandidateNonce, "pinned=%v", at.pinned())
	}
}

// ChainDepNoncesQuery answers the same four nonces the wire reply carries, in
// whichever layout the era serialises, so a client reading them from either
// sees one value.
func TestChainDepNoncesMatchTheWireReply(t *testing.T) {
	t.Parallel()

	fill := func(b byte) []byte {
		out := make([]byte, 32)
		for i := range out {
			out[i] = b
		}
		return out
	}
	for name, era := range map[string]eras.EraDesc{
		"praos":  eras.ConwayEraDesc,
		"tpraos": eras.AlonzoEraDesc,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			require.NoError(t, seedDB(t, db).SetEpoch(
				0, 0, fill(0x11), fill(0x22), fill(0x33), fill(0x44),
				era.Id, 1, 1000, nil,
			))
			ls := newChainDepStateLedger(t, db, era)

			result, err := ls.queryInTxn(
				t.Context(), &ChainDepNoncesQuery{}, QueryPoint{}, 0, nil,
			)
			require.NoError(t, err)
			nonces, ok := result.(ChainDepNonces)
			require.True(t, ok, "answered %T", result)

			want := func(b byte) lcommon.Nonce {
				return lcommon.Nonce{
					Type: lcommon.NonceTypeNonce, Value: [32]byte(fill(b)),
				}
			}
			assert.Equal(t, want(0x11), nonces.Epoch)
			assert.Equal(t, want(0x22), nonces.Evolving)
			assert.Equal(t, want(0x33), nonces.Candidate)
			assert.Equal(t, want(0x44), nonces.LastEpochLastAncestor)

			wire, err := ls.Query(
				t.Context(), chainDepStateQuery(era.Id), QueryPoint{},
			)
			require.NoError(t, err)
			encoded, err := cbor.Encode(wire.([]any)[0])
			require.NoError(t, err)
			var decoded olocalstatequery.DebugChainDepStateResult
			require.NoError(t, decoded.UnmarshalCBOR(encoded))
			require.NotNil(t, decoded.EpochNonce)
			assert.Equal(t, nonces.Epoch, *decoded.EpochNonce)
			assert.Equal(t, nonces.Evolving, decoded.EvolvingNonce)
			assert.Equal(t, nonces.Candidate, decoded.CandidateNonce)
			// The fourth nonce sits in a different field per layout: Praos
			// names it the last epoch block nonce, TPraos carries it as the
			// tick state's previous-hash nonce.
			lastAncestor := decoded.LastEpochBlockNonce
			if name == "tpraos" {
				lastAncestor = decoded.PreviousEpochNonce
			}
			require.NotNil(t, lastAncestor)
			assert.Equal(t, nonces.LastEpochLastAncestor, *lastAncestor)
		})
	}
}
