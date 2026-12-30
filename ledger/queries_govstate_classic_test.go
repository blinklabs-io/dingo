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
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// The classic ledger epoch the tests query in starts at slot 2000 and is
// 432000 slots long. With security parameter 432 and active slot coefficient
// 0.05 the stability window is 25920 slots, so the slot of no return, two
// windows before the next epoch, is 434000 - 51840 = 382160.
const (
	classicGovEpoch        = 20
	classicGovEpochStart   = 2000
	classicGovEpochLength  = 432000
	classicGovBeforeNoRet  = 2050
	classicGovAfterNoRet   = 400000
	classicGovUpdateQuorum = 2
)

func classicGovRat(n, d int64) *cbor.Rat {
	return &cbor.Rat{Rat: big.NewRat(n, d)}
}

func classicGovBabbagePParams(maxTxSize uint) *babbage.BabbageProtocolParameters {
	return &babbage.BabbageProtocolParameters{
		MinFeeA:            44,
		MinFeeB:            155381,
		MaxBlockBodySize:   90112,
		MaxTxSize:          maxTxSize,
		MaxBlockHeaderSize: 1100,
		KeyDeposit:         2000000,
		PoolDeposit:        500000000,
		MaxEpoch:           18,
		NOpt:               500,
		A0:                 classicGovRat(3, 10),
		Rho:                classicGovRat(3, 1000),
		Tau:                classicGovRat(1, 5),
		ProtocolMajor:      7,
		MinPoolCost:        340000000,
		AdaPerUtxoByte:     4310,
		CostModels:         map[uint][]int64{0: {1, 2, 3}},
		ExecutionCosts: lcommon.ExUnitPrice{
			MemPrice:  classicGovRat(577, 10000),
			StepPrice: classicGovRat(721, 10000000),
		},
		MaxTxExUnits:         lcommon.ExUnits{Memory: 14000000, Steps: 10000000000},
		MaxBlockExUnits:      lcommon.ExUnits{Memory: 62000000, Steps: 20000000000},
		MaxValueSize:         5000,
		CollateralPercentage: 150,
		MaxCollateralInputs:  3,
	}
}

func classicGovShelleyPParams(maxTxSize uint) *shelley.ShelleyProtocolParameters {
	return &shelley.ShelleyProtocolParameters{
		MinFeeA:            44,
		MinFeeB:            155381,
		MaxBlockBodySize:   65536,
		MaxTxSize:          maxTxSize,
		MaxBlockHeaderSize: 1100,
		KeyDeposit:         2000000,
		PoolDeposit:        500000000,
		MaxEpoch:           18,
		NOpt:               150,
		A0:                 classicGovRat(3, 10),
		Rho:                classicGovRat(3, 1000),
		Tau:                classicGovRat(1, 5),
		Decentralization:   classicGovRat(1, 2),
		ProtocolMajor:      2,
		MinUtxoValue:       1000000,
		MinPoolCost:        340000000,
	}
}

// classicGovLedger returns a ledger in epoch 20 of era, whose parameters are
// current and whose epoch 19 parameters are previous, with the database tip
// at tipSlot and Shelley genesis update quorum classicGovUpdateQuorum.
func classicGovLedger(
	t *testing.T,
	era eras.EraDesc,
	current, previous lcommon.ProtocolParameters,
	tipSlot uint64,
) (*LedgerState, *database.Database) {
	t.Helper()
	return classicGovLedgerAfter(t, era, era.Id, current, previous, tipSlot)
}

// classicGovLedgerAfter is classicGovLedger with epoch 19 in era previousEra.
// Epoch 19 has no parameters row when it is not in era's, so its parameters
// stand as the current ones.
func classicGovLedgerAfter(
	t *testing.T,
	era eras.EraDesc,
	previousEra uint,
	current, previous lcommon.ProtocolParameters,
	tipSlot uint64,
) (*LedgerState, *database.Database) {
	t.Helper()
	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	shelleyGenesisJSON := completeTestShelleyGenesisJSON(
		t,
		map[string]any{
			"activeSlotsCoeff": 0.05,
			"securityParam":    432,
			"slotLength":       1,
			"epochLength":      classicGovEpochLength,
			"systemStart":      "2022-10-25T00:00:00Z",
			"updateQuorum":     classicGovUpdateQuorum,
		},
		nil,
	)
	cfg := newTestEraHistoryCfg(t)
	require.NoError(t, completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(
		strings.NewReader(shelleyGenesisJSON),
	))
	ls.config.CardanoNodeConfig = cfg
	ls.currentEra = era
	ls.currentPParams = current
	ls.currentEpoch = models.Epoch{
		EpochId:       classicGovEpoch,
		StartSlot:     classicGovEpochStart,
		LengthInSlots: classicGovEpochLength,
		EraId:         era.Id,
	}
	ls.publishSnapshotsLocked()
	eraID := era.Id
	require.NoError(t, seedDB(t, db).SetEpoch(
		1000, classicGovEpoch-1, nil, nil, nil, nil, previousEra, 1000, 1000,
		nil,
	))
	require.NoError(t, seedDB(t, db).SetEpoch(
		classicGovEpochStart, classicGovEpoch, nil, nil, nil, nil, eraID,
		1000, classicGovEpochLength, nil,
	))
	if previousEra == eraID {
		prev, err := cbor.Encode(previous)
		require.NoError(t, err)
		require.NoError(t, seedDB(t, db).SetPParams(
			prev, 1000, classicGovEpoch-1, eraID, nil,
		))
	}
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(tipSlot, repeatedBytes(32, 0x0b)),
	}, nil))
	return ls, db
}

// classicGovProposal is a proposal row: genesis key byte, the slot it was
// added at, the epoch it targets and its update's raw CBOR.
type classicGovProposal struct {
	key    byte
	slot   uint64
	target uint64
	update []byte
}

func seedClassicGovProposals(
	t *testing.T,
	db *database.Database,
	proposals ...classicGovProposal,
) {
	t.Helper()
	changes := make([]PParamUpdateChange, 0, len(proposals))
	for _, p := range proposals {
		changes = append(changes, PParamUpdateChange{
			Update: models.PParamUpdate{
				GenesisHash: bytes.Repeat([]byte{p.key}, 28),
				Cbor:        p.update,
				AddedSlot:   p.slot,
				Epoch:       p.target,
			},
		})
	}
	seedLedgerOf(t, db).stageLedgerChanges(
		nil, LedgerChanges{PParamUpdates: changes},
	)
}

// classicGovKey is the CBOR of a 28-byte genesis key hash made of b.
func classicGovKey(b byte) []byte {
	return append([]byte{0x58, 0x1c}, bytes.Repeat([]byte{b}, 28)...)
}

// classicGovMaxTx is the CBOR of an update map setting only maxTxSize (key 3)
// to n, which must be between 256 and 65535.
func classicGovMaxTx(n uint16) []byte {
	return []byte{0xa1, 0x03, 0x19, byte(n >> 8), byte(n)}
}

func classicGovJoin(parts ...[]byte) []byte {
	return bytes.Join(parts, nil)
}

func classicGovEncode(t *testing.T, v any) []byte {
	t.Helper()
	out, err := cbor.Encode(v)
	require.NoError(t, err)
	return out
}

// classicGovAsk answers GetGovState through the leaf dispatcher the server
// uses and returns the encoded reply.
func classicGovAsk(
	t *testing.T,
	ls *LedgerState,
	at QueryPoint,
) []byte {
	t.Helper()
	reply, err := ls.queryShelleyLeaf(
		context.Background(),
		&olocalstatequery.ShelleyGovStateQuery{},
		at,
		nil,
		0,
	)
	require.NoError(t, err)
	return classicGovEncode(t, reply)
}

// The reference answers GetGovState before Conway with ShelleyGovState, a
// five-element array: the current proposals, the future proposals, the
// current, previous and future parameters. Each proposal map is keyed by
// genesis key hash and holds the era's parameter update. Cardano.Ledger.
// Shelley.Governance encodes it, and FuturePParams as [0], [1, pp] or
// [2, [] | [pp]].
func TestQueryShelleyGovStateBabbageAnswersShelleyGovState(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	ls, db := classicGovLedger(
		t, eras.BabbageEraDesc, current, previous, classicGovAfterNoRet,
	)
	seedClassicGovProposals(t, db,
		// A proposal for this epoch and one for the next, which the
		// reference holds apart.
		classicGovProposal{0x01, 2010, classicGovEpoch, classicGovMaxTx(20000)},
		classicGovProposal{0x02, 390000, classicGovEpoch + 1, classicGovMaxTx(20001)},
	)

	got := classicGovAsk(t, ls, QueryPoint{})

	want := classicGovJoin(
		[]byte{0x81, 0x85},
		[]byte{0xa1}, classicGovKey(0x01), classicGovMaxTx(20000),
		[]byte{0xa1}, classicGovKey(0x02), classicGovMaxTx(20001),
		classicGovEncode(t, current),
		classicGovEncode(t, previous),
		// One proposal is short of the quorum of two, and the slot of no
		// return has passed: NoPParamsUpdate.
		[]byte{0x81, 0x00},
	)
	require.Equal(t, want, got)
}

func TestQueryShelleyGovStateBabbageQuorumPredictsFuturePParams(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	adopted := classicGovBabbagePParams(20000)
	proposals := []classicGovProposal{
		{0x01, 2010, classicGovEpoch, classicGovMaxTx(20000)},
		{0x02, 2020, classicGovEpoch, classicGovMaxTx(20000)},
	}
	for _, tc := range []struct {
		name   string
		tip    uint64
		future []byte
	}{
		{
			// Before the slot of no return the prediction is potential:
			// [2, [pp]].
			name: "before the slot of no return",
			tip:  classicGovBeforeNoRet,
			future: classicGovJoin(
				[]byte{0x82, 0x02, 0x81}, classicGovEncode(t, adopted),
			),
		},
		{
			// After it the update is definite: [1, pp].
			name: "after the slot of no return",
			tip:  classicGovAfterNoRet,
			future: classicGovJoin(
				[]byte{0x82, 0x01}, classicGovEncode(t, adopted),
			),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ls, db := classicGovLedger(
				t, eras.BabbageEraDesc, current, previous, tc.tip,
			)
			seedClassicGovProposals(t, db, proposals...)

			got := classicGovAsk(t, ls, QueryPoint{})

			want := classicGovJoin(
				[]byte{0x81, 0x85},
				[]byte{0xa2},
				classicGovKey(0x01), classicGovMaxTx(20000),
				classicGovKey(0x02), classicGovMaxTx(20000),
				[]byte{0xa0},
				classicGovEncode(t, current),
				classicGovEncode(t, previous),
				tc.future,
			)
			require.Equal(t, want, got)
		})
	}
}

func TestQueryShelleyGovStateBabbageWithoutProposals(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	ls, _ := classicGovLedger(
		t, eras.BabbageEraDesc, current, previous, classicGovBeforeNoRet,
	)

	got := classicGovAsk(t, ls, QueryPoint{})

	want := classicGovJoin(
		[]byte{0x81, 0x85, 0xa0, 0xa0},
		classicGovEncode(t, current),
		classicGovEncode(t, previous),
		// No update reached quorum, but the slot of no return is ahead:
		// PotentialPParamsUpdate Nothing.
		[]byte{0x82, 0x02, 0x80},
	)
	require.Equal(t, want, got)
}

func TestQueryShelleyGovStateShelleyAnswersShelleyGovState(t *testing.T) {
	t.Parallel()

	current := classicGovShelleyPParams(16384)
	previous := classicGovShelleyPParams(16000)
	ls, db := classicGovLedger(
		t, eras.ShelleyEraDesc, current, previous, classicGovBeforeNoRet,
	)
	seedClassicGovProposals(t, db,
		classicGovProposal{0x03, 2010, classicGovEpoch, classicGovMaxTx(20000)},
	)

	got := classicGovAsk(t, ls, QueryPoint{})

	want := classicGovJoin(
		[]byte{0x81, 0x85},
		[]byte{0xa1}, classicGovKey(0x03), classicGovMaxTx(20000),
		[]byte{0xa0},
		classicGovEncode(t, current),
		classicGovEncode(t, previous),
		[]byte{0x82, 0x02, 0x80},
	)
	require.Equal(t, want, got)
}

// A key's newest proposal replaces its earlier one, and a pinned point sees
// only the proposals added at or before it.
func TestQueryShelleyGovStateBabbageProposalsFollowThePoint(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	ls, db := classicGovLedger(
		t, eras.BabbageEraDesc, current, previous, classicGovAfterNoRet,
	)
	seedClassicGovProposals(t, db,
		classicGovProposal{0x01, 2010, classicGovEpoch, classicGovMaxTx(20000)},
		classicGovProposal{0x01, 2030, classicGovEpoch, classicGovMaxTx(25000)},
	)
	wantAt := func(update, future []byte) []byte {
		return classicGovJoin(
			[]byte{0x81, 0x85},
			[]byte{0xa1}, classicGovKey(0x01), update,
			[]byte{0xa0},
			classicGovEncode(t, current),
			classicGovEncode(t, previous),
			future,
		)
	}

	require.Equal(t, wantAt(classicGovMaxTx(25000), []byte{0x81, 0x00}),
		classicGovAsk(t, ls, QueryPoint{}),
		"the newest proposal of a key stands")
	// At slot 2015 only the first proposal exists, and the slot of no
	// return is ahead.
	require.Equal(t, wantAt(classicGovMaxTx(20000), []byte{0x82, 0x02, 0x80}),
		classicGovAsk(t, ls, QueryPoint{Slot: 2015, Hash: repeatedBytes(32, 0x0c)}),
		"a pinned point sees the proposals added by then")
}

// The reference holds an update as its own decoded value, so it answers the
// update's map with definite length and ascending keys whatever the
// transaction carried.
func TestQueryShelleyGovStateBabbageOrdersTheUpdateFields(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	ls, db := classicGovLedger(
		t, eras.BabbageEraDesc, current, previous, classicGovBeforeNoRet,
	)
	seedClassicGovProposals(t, db, classicGovProposal{
		key: 0x01, slot: 2010, target: classicGovEpoch,
		// An indefinite-length map: maxTxSize, then minFeeA.
		update: []byte{0xbf, 0x03, 0x19, 0x4e, 0x20, 0x00, 0x18, 0x2c, 0xff},
	})

	got := classicGovAsk(t, ls, QueryPoint{})

	want := classicGovJoin(
		[]byte{0x81, 0x85},
		[]byte{0xa1}, classicGovKey(0x01),
		[]byte{0xa2, 0x00, 0x18, 0x2c, 0x03, 0x19, 0x4e, 0x20},
		[]byte{0xa0},
		classicGovEncode(t, current),
		classicGovEncode(t, previous),
		[]byte{0x82, 0x02, 0x80},
	)
	require.Equal(t, want, got)
}

func classicGovAlonzoPParams(maxTxSize uint) *alonzo.AlonzoProtocolParameters {
	return &alonzo.AlonzoProtocolParameters{
		MinFeeA:            44,
		MinFeeB:            155381,
		MaxBlockBodySize:   65536,
		MaxTxSize:          maxTxSize,
		MaxBlockHeaderSize: 1100,
		KeyDeposit:         2000000,
		PoolDeposit:        500000000,
		MaxEpoch:           18,
		NOpt:               500,
		A0:                 classicGovRat(3, 10),
		Rho:                classicGovRat(3, 1000),
		Tau:                classicGovRat(1, 5),
		Decentralization:   classicGovRat(0, 1),
		ProtocolMajor:      5,
		MinPoolCost:        340000000,
		AdaPerUtxoByte:     34482,
		CostModels:         map[uint][]int64{0: {1, 2, 3}},
		ExecutionCosts: lcommon.ExUnitPrice{
			MemPrice:  classicGovRat(577, 10000),
			StepPrice: classicGovRat(721, 10000000),
		},
		MaxTxExUnits:         lcommon.ExUnits{Memory: 10000000, Steps: 10000000000},
		MaxBlockExUnits:      lcommon.ExUnits{Memory: 50000000, Steps: 40000000000},
		MaxValueSize:         5000,
		CollateralPercentage: 150,
		MaxCollateralInputs:  3,
	}
}

// A proposal made in the epoch before the era changed to Alonzo reaches the
// epoch as the reference translates it, the Mary update without its
// minUTxOValue (key 15), which Alonzo removed. It counts towards the quorum
// as that update.
func TestQueryShelleyGovStateTranslatesProposalsCarriedIntoAlonzo(t *testing.T) {
	t.Parallel()

	current := classicGovAlonzoPParams(16384)
	ls, db := classicGovLedgerAfter(
		t, eras.AlonzoEraDesc, eras.MaryEraDesc.Id, current, nil,
		classicGovBeforeNoRet,
	)
	// {3: 20000, 15: 1000000}
	mary := []byte{0xa2, 0x03, 0x19, 0x4e, 0x20, 0x0f, 0x1a, 0x00, 0x0f, 0x42, 0x40}
	seedClassicGovProposals(t, db,
		classicGovProposal{0x01, 1500, classicGovEpoch, mary},
		classicGovProposal{0x02, 1600, classicGovEpoch, mary},
	)

	got := classicGovAsk(t, ls, QueryPoint{})

	want := classicGovJoin(
		[]byte{0x81, 0x85},
		[]byte{0xa2},
		classicGovKey(0x01), classicGovMaxTx(20000),
		classicGovKey(0x02), classicGovMaxTx(20000),
		[]byte{0xa0},
		classicGovEncode(t, current),
		classicGovEncode(t, current),
		classicGovJoin(
			[]byte{0x82, 0x02, 0x81},
			classicGovEncode(t, classicGovAlonzoPParams(20000)),
		),
	)
	require.Equal(t, want, got)
}

// A proposal made in the epoch before the era changed to Babbage reaches the
// epoch as the reference translates it: without d (key 12) and extraEntropy
// (key 13), which Babbage removed, and with coinsPerUTxOWord (key 17) turned
// into coinsPerUTxOByte by integer division by 8.
func TestQueryShelleyGovStateTranslatesProposalsCarriedIntoBabbage(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	ls, db := classicGovLedgerAfter(
		t, eras.BabbageEraDesc, eras.AlonzoEraDesc.Id, current, nil,
		classicGovBeforeNoRet,
	)
	// {3: 20000, 12: 1/2, 13: [0], 17: 34495}
	alonzoUpdate := []byte{
		0xa4, 0x03, 0x19, 0x4e, 0x20,
		0x0c, 0xd8, 0x1e, 0x82, 0x01, 0x02,
		0x0d, 0x81, 0x00,
		0x11, 0x19, 0x86, 0xbf,
	}
	seedClassicGovProposals(t, db,
		classicGovProposal{0x01, 1500, classicGovEpoch, alonzoUpdate},
		classicGovProposal{0x02, 1600, classicGovEpoch, alonzoUpdate},
	)

	got := classicGovAsk(t, ls, QueryPoint{})

	// {3: 20000, 17: 4311}
	translated := []byte{0xa2, 0x03, 0x19, 0x4e, 0x20, 0x11, 0x19, 0x10, 0xd7}
	adopted := classicGovBabbagePParams(20000)
	adopted.AdaPerUtxoByte = 4311
	want := classicGovJoin(
		[]byte{0x81, 0x85},
		[]byte{0xa2},
		classicGovKey(0x01), translated,
		classicGovKey(0x02), translated,
		[]byte{0xa0},
		classicGovEncode(t, current),
		classicGovEncode(t, current),
		classicGovJoin([]byte{0x82, 0x02, 0x81}, classicGovEncode(t, adopted)),
	)
	require.Equal(t, want, got)
}

// The reference holds an update as its decoded value and encodes that value,
// so the reply carries each field in the reference's encoding whatever the
// transaction carried: minimal integers, a reduced rational in a
// definite-length list and a cost model list longer than 23 parameters as
// indefinite-length.
func TestQueryShelleyGovStateReencodesTheUpdateValues(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	ls, db := classicGovLedger(
		t, eras.BabbageEraDesc, current, previous, classicGovBeforeNoRet,
	)
	costs := make([]int64, 175)
	for i := range costs {
		costs[i] = int64(i) + 1
	}
	definiteCosts := classicGovEncode(t, costs)
	indefiniteCosts := classicGovJoin(
		[]byte{0x9f}, definiteCosts[2:], []byte{0xff},
	)
	update := classicGovJoin(
		[]byte{0xa3},
		// maxTxSize 20000 in a four-byte head.
		[]byte{0x03, 0x1a, 0x00, 0x00, 0x4e, 0x20},
		// a0 2/4 as an indefinite-length list.
		[]byte{0x09, 0xd8, 0x1e, 0x9f, 0x02, 0x04, 0xff},
		// A PlutusV2 cost model as a definite-length list.
		[]byte{0x12, 0xa1, 0x01}, definiteCosts,
	)
	seedClassicGovProposals(t, db, classicGovProposal{
		key: 0x01, slot: 2010, target: classicGovEpoch, update: update,
	})

	got := classicGovAsk(t, ls, QueryPoint{})

	want := classicGovJoin(
		[]byte{0x81, 0x85},
		[]byte{0xa1}, classicGovKey(0x01),
		[]byte{0xa3},
		[]byte{0x03, 0x19, 0x4e, 0x20},
		[]byte{0x09, 0xd8, 0x1e, 0x82, 0x01, 0x02},
		[]byte{0x12, 0xa1, 0x01}, indefiniteCosts,
		[]byte{0xa0},
		classicGovEncode(t, current),
		classicGovEncode(t, previous),
		[]byte{0x82, 0x02, 0x80},
	)
	require.Equal(t, want, got)
}

// The reference's state in the first epoch after Byron is translated from the
// Byron one with no parameter update expected, and no epoch boundary rule
// runs into that epoch. The future parameters stay NoPParamsUpdate until a
// proposal for the epoch is accepted, and the previous parameters are the
// current ones.
func TestQueryShelleyGovStateFirstEpochAfterByron(t *testing.T) {
	t.Parallel()

	current := classicGovShelleyPParams(16384)
	t.Run("without a proposal", func(t *testing.T) {
		t.Parallel()
		ls, _ := classicGovLedgerAfter(
			t, eras.ShelleyEraDesc, eras.ByronEraDesc.Id, current, nil,
			classicGovBeforeNoRet,
		)

		got := classicGovAsk(t, ls, QueryPoint{})

		want := classicGovJoin(
			[]byte{0x81, 0x85, 0xa0, 0xa0},
			classicGovEncode(t, current),
			classicGovEncode(t, current),
			[]byte{0x81, 0x00},
		)
		require.Equal(t, want, got)
	})
	t.Run("with a proposal", func(t *testing.T) {
		t.Parallel()
		ls, db := classicGovLedgerAfter(
			t, eras.ShelleyEraDesc, eras.ByronEraDesc.Id, current, nil,
			classicGovBeforeNoRet,
		)
		seedClassicGovProposals(t, db,
			classicGovProposal{0x03, 2010, classicGovEpoch, classicGovMaxTx(20000)},
		)

		got := classicGovAsk(t, ls, QueryPoint{})

		want := classicGovJoin(
			[]byte{0x81, 0x85},
			[]byte{0xa1}, classicGovKey(0x03), classicGovMaxTx(20000),
			[]byte{0xa0},
			classicGovEncode(t, current),
			classicGovEncode(t, current),
			[]byte{0x82, 0x02, 0x80},
		)
		require.Equal(t, want, got)
	})
}

// A ledger that has published no state and has no epoch record has no era to
// answer GetGovState in, which is an error, not a panic.
func TestQueryShelleyGovStateRefusesWithoutAnEra(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := &LedgerState{
		db:         db,
		currentEra: eras.ConwayEraDesc,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	attachQueryLiveUtxoSet(t, ls, db)

	require.NotPanics(t, func() {
		_, err := ls.queryShelleyLeaf(
			context.Background(),
			&olocalstatequery.ShelleyGovStateQuery{},
			QueryPoint{},
			nil,
			0,
		)
		require.Error(t, err)
	})
}

// The reference solidifies the future parameters on each tick before the
// epoch boundary sets them potential again, so the state after an epoch's
// first block reports a potential update even past the slot of no return. Only
// a later block of the epoch makes it definite.
func TestQueryShelleyGovStateFirstBlockOfEpochIsPotential(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	adopted := classicGovBabbagePParams(20000)
	for _, tc := range []struct {
		name     string
		prevSlot uint64
		future   []byte
	}{
		{
			name:     "first block of the epoch",
			prevSlot: classicGovEpochStart - 10,
			future: classicGovJoin(
				[]byte{0x82, 0x02, 0x81}, classicGovEncode(t, adopted),
			),
		},
		{
			name:     "later block of the epoch",
			prevSlot: classicGovBeforeNoRet,
			future: classicGovJoin(
				[]byte{0x82, 0x01}, classicGovEncode(t, adopted),
			),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ls, db := classicGovLedger(
				t, eras.BabbageEraDesc, current, previous,
				classicGovAfterNoRet,
			)
			seedClassicGovProposals(t, db,
				classicGovProposal{0x01, 1500, classicGovEpoch, classicGovMaxTx(20000)},
				classicGovProposal{0x02, 1600, classicGovEpoch, classicGovMaxTx(20000)},
			)
			prevHash := repeatedBytes(32, 0x0a)
			require.NoError(t, db.BlockCreate(models.Block{
				Slot: tc.prevSlot, Hash: prevHash,
				PrevHash: repeatedBytes(32, 0x09), Cbor: []byte{0x80},
				Number: 1, Type: babbage.BlockTypeBabbage,
			}, nil))
			require.NoError(t, db.BlockCreate(models.Block{
				Slot: classicGovAfterNoRet, Hash: repeatedBytes(32, 0x0b),
				PrevHash: prevHash, Cbor: []byte{0x80},
				Number: 2, Type: babbage.BlockTypeBabbage,
			}, nil))

			got := classicGovAsk(t, ls, QueryPoint{})

			want := classicGovJoin(
				[]byte{0x81, 0x85},
				[]byte{0xa2},
				classicGovKey(0x01), classicGovMaxTx(20000),
				classicGovKey(0x02), classicGovMaxTx(20000),
				[]byte{0xa0},
				classicGovEncode(t, current),
				classicGovEncode(t, previous),
				tc.future,
			)
			require.Equal(t, want, got)
		})
	}
}

// A query that holds a transaction reads the epoch's previous block from that
// transaction, not the live primary chain: a rollback after a LocalStateQuery
// acquire must not change the acquired view's FuturePParams. The live chain
// here holds no blocks, so reading it would report the first block of the
// epoch as a later one.
func TestQueryShelleyGovStateHeldTxnIgnoresLiveChain(t *testing.T) {
	t.Parallel()

	current := classicGovBabbagePParams(16384)
	previous := classicGovBabbagePParams(16000)
	adopted := classicGovBabbagePParams(20000)
	ls, db := classicGovLedger(
		t, eras.BabbageEraDesc, current, previous, classicGovAfterNoRet,
	)
	seedClassicGovProposals(t, db,
		classicGovProposal{0x01, 1500, classicGovEpoch, classicGovMaxTx(20000)},
		classicGovProposal{0x02, 1600, classicGovEpoch, classicGovMaxTx(20000)},
	)
	prevHash := repeatedBytes(32, 0x0a)
	require.NoError(t, db.BlockCreate(models.Block{
		Slot: classicGovEpochStart - 10, Hash: prevHash,
		PrevHash: repeatedBytes(32, 0x09), Cbor: []byte{0x80},
		Number: 1, Type: babbage.BlockTypeBabbage,
	}, nil))
	require.NoError(t, db.BlockCreate(models.Block{
		Slot: classicGovAfterNoRet, Hash: repeatedBytes(32, 0x0b),
		PrevHash: prevHash, Cbor: []byte{0x80},
		Number: 2, Type: babbage.BlockTypeBabbage,
	}, nil))
	cm, err := chain.NewManager(context.Background(), newTestDB(t), nil)
	require.NoError(t, err)
	ls.chain = cm.PrimaryChain()

	txn := db.Transaction(context.Background(), false)
	t.Cleanup(func() { _ = txn.Rollback() })
	reply, err := ls.queryShelleyLeaf(
		context.Background(),
		&olocalstatequery.ShelleyGovStateQuery{},
		QueryPoint{},
		dbadapter.Txn(txn),
		0,
	)
	require.NoError(t, err)

	want := classicGovJoin(
		[]byte{0x81, 0x85},
		[]byte{0xa2},
		classicGovKey(0x01), classicGovMaxTx(20000),
		classicGovKey(0x02), classicGovMaxTx(20000),
		[]byte{0xa0},
		classicGovEncode(t, current),
		classicGovEncode(t, previous),
		classicGovJoin([]byte{0x82, 0x02, 0x81}, classicGovEncode(t, adopted)),
	)
	require.Equal(t, want, classicGovEncode(t, reply))
}
