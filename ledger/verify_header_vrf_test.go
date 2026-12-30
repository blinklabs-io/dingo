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
	"errors"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The fixture below takes its registration history, epoch geometry and capture
// slot from a Dijkstra test network: 21600-slot epochs from slot 0, a pool
// registered four times on one VRF key and re-registered on another at slot
// 639855 (inside epoch 29), the mark snapshot that elects epoch 31 captured at
// 647999, and a block at slot 678720 (epoch 31).
//
// That network ran a ledger revision that merged future pool parameters before
// SNAP, so its own blocks elected on the rotated key from epoch 31. The
// expectations here follow the current rule, which merges them after SNAP in
// POOLUPDATE.
const (
	musashiEpochLength   = 21_600
	musashiRotationSlot  = 639_855 // epoch 29
	musashiMark30Capture = 647_999 // last slot of epoch 29
	musashiBlockSlot     = 678_720 // epoch 31
	musashiBlockEpoch    = 31
	// The cutoff the code derives: the last slot of epoch 28.
	musashiLaggedCutoff = 626_399
)

// musashiEpochs builds an epoch cache of 21600-slot epochs, all stamped with
// one era. The era is a parameter so tests can show that the parameter cutoff
// does not depend on it.
func musashiEpochs(from, to uint64, eraId uint, nonce []byte) []models.Epoch {
	epochs := make([]models.Epoch, 0, to-from+1)
	for e := from; e <= to; e++ {
		epochs = append(epochs, models.Epoch{
			EpochId:       e,
			StartSlot:     e * musashiEpochLength,
			LengthInSlots: musashiEpochLength,
			EraId:         eraId,
			Nonce:         nonce,
		})
	}
	return epochs
}

// seedMusashiRotation writes the registration history: four
// registrations on oldKey, then the rotation to newKey inside the epoch the
// electing snapshot is captured in.
func seedMusashiRotation(
	t *testing.T,
	ls *LedgerState,
	pool lcommon.PoolKeyHash,
	oldKey, newKey []byte,
) {
	t.Helper()
	for _, slot := range []uint64{334_940, 337_768, 369_168, 369_195} {
		seedPoolRegistrationAtSlot(t, ls.db, pool[:], oldKey, slot)
	}
	seedPoolRegistrationAtSlot(t, ls.db, pool[:], newKey, musashiRotationSlot)
	seedPoolStakeSnapshotOfTypeAtSlot(t, ls.db, 30,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000,
		musashiMark30Capture)
}

// TestElectingVrfKeyHashLagsPoolParamsInDijkstra pins the lagged cutoff in
// Dijkstra. Its EPOCH rule runs POOLREAP before SNAP, but merges
// psFutureStakePoolParams into psStakePools only in POOLUPDATE, after SNAP. A
// re-registration submitted during the captured epoch is therefore not in the
// snapshot, and the pool is still elected on its earlier key.
func TestElectingVrfKeyHashLagsPoolParamsInDijkstra(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{61}, 61, tamperNone)
	tb.block.slot = musashiBlockSlot
	ls, _ := newEligibilityTestLedger(t, nonce)
	ls.epochCache = musashiEpochs(26, 31, dijkstra.EraIdDijkstra, nonce)
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	oldKey := bytes.Repeat([]byte{0x94}, 32)
	newKey := bytes.Repeat([]byte{0x44}, 32)
	seedMusashiRotation(t, ls, pool, oldKey, newKey)

	epochCache := ls.epochCacheSnapshot()
	snap := ls.resolveElectingSnapshot(
		tb.block, musashiBlockEpoch, pool, epochCache,
	)
	cutoff, captured, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
		snap, epochCache,
	)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, uint64(musashiLaggedCutoff), cutoff,
		"Dijkstra merges re-registrations after SNAP, so parameters lag the "+
			"capture by one epoch")
	assert.Equal(t, uint64(musashiMark30Capture), captured)
	require.Less(t, uint64(musashiLaggedCutoff), uint64(musashiRotationSlot),
		"the rotation must land after the lagged cutoff and before the "+
			"capture, or both cutoffs resolve the same key")
	require.Less(t, uint64(musashiRotationSlot), uint64(musashiMark30Capture))

	gotKey, ok, err := ls.electingVrfKeyHash(
		tb.block, musashiBlockEpoch, pool,
	)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, oldKey, gotKey.Bytes(),
		"a rotation in epoch 29 elects from epoch 32, not epoch 31")
}

// TestVerifyRegisteredVrfKeyDefersARotationInsideTheCapturedEpochInDijkstra
// pins the same lag at the header check itself, with the block's own VRF key
// rather than a fixture hash: a header on the rotated key is rejected while the
// electing snapshot still carries the earlier one.
func TestVerifyRegisteredVrfKeyDefersARotationInsideTheCapturedEpochInDijkstra(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{62}, 62, tamperNone)
	tb.block.slot = musashiBlockSlot
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.epochCache = musashiEpochs(
		26, 31, dijkstra.EraIdDijkstra, tb.epochNonce,
	)
	ls.publishSnapshotsLocked()

	headerVrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, headerVrfKey)

	pool := lcommon.PoolKeyHash(tb.block.IssuerVkey().Hash())
	rotatedKeyHash := lcommon.Blake2b256Hash(headerVrfKey).Bytes()
	preRotationKeyHash := bytes.Repeat([]byte{0x94}, 32)
	require.NotEqual(t, preRotationKeyHash, rotatedKeyHash)

	seedMusashiRotation(t, ls, pool, preRotationKeyHash, rotatedKeyHash)

	require.ErrorContains(
		t,
		ls.verifyRegisteredVrfKey(tb.block, musashiBlockEpoch),
		"does not match registered VRF key",
		"the rotated key is not in the snapshot electing epoch 31",
	)
}

// TestElectingVrfKeyHashLagsPoolParamsBeforeDijkstra pins the same cutoff on the
// identical fixture in Conway, where SNAP runs before the POOLREAP that merges
// re-registrations.
func TestElectingVrfKeyHashLagsPoolParamsBeforeDijkstra(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{63}, 63, tamperNone)
	tb.block.slot = musashiBlockSlot
	ls, _ := newEligibilityTestLedger(t, nonce)
	ls.epochCache = musashiEpochs(26, 31, conway.EraIdConway, nonce)
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	oldKey := bytes.Repeat([]byte{0x94}, 32)
	newKey := bytes.Repeat([]byte{0x44}, 32)
	seedMusashiRotation(t, ls, pool, oldKey, newKey)

	epochCache := ls.epochCacheSnapshot()
	snap := ls.resolveElectingSnapshot(
		tb.block, musashiBlockEpoch, pool, epochCache,
	)
	cutoff, captured, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
		snap, epochCache,
	)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, uint64(musashiLaggedCutoff), cutoff,
		"Conway takes the snapshot before the merge, so parameters lag the "+
			"capture by one epoch")
	assert.Equal(t, uint64(musashiMark30Capture), captured)

	gotKey, ok, err := ls.electingVrfKeyHash(
		tb.block, musashiBlockEpoch, pool,
	)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, oldKey, gotKey.Bytes(),
		"a re-registration inside the captured epoch is deferred past SNAP "+
			"in Conway")
}

// TestElectingPoolParamsCutoffSlotLagsAcrossTheDijkstraTransition pins the
// transition boundary: CapturedSlot is in the outgoing Conway epoch, while
// mark(30) was produced after translation by Dijkstra's EPOCH rule. Both rules
// merge re-registrations after SNAP, so the cutoff lags here too.
func TestElectingPoolParamsCutoffSlotLagsAcrossTheDijkstraTransition(
	t *testing.T,
) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{64}, 64, tamperNone)
	tb.block.slot = musashiBlockSlot
	ls, _ := newEligibilityTestLedger(t, nonce)

	// Epoch 29 -- the epoch the electing snapshot is captured in -- is the
	// last Conway epoch; epochs 30 and 31, including the block's own, are
	// Dijkstra.
	epochs := musashiEpochs(26, 29, conway.EraIdConway, nonce)
	epochs = append(
		epochs,
		musashiEpochs(30, 31, dijkstra.EraIdDijkstra, nonce)...,
	)
	ls.epochCache = epochs
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	oldKey := bytes.Repeat([]byte{0x94}, 32)
	newKey := bytes.Repeat([]byte{0x44}, 32)
	seedMusashiRotation(t, ls, pool, oldKey, newKey)

	epochCache := ls.epochCacheSnapshot()
	snap := ls.resolveElectingSnapshot(
		tb.block, musashiBlockEpoch, pool, epochCache,
	)
	cutoff, _, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
		snap, epochCache,
	)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, uint64(musashiLaggedCutoff), cutoff,
		"mark(30) is frozen before epoch 29's re-registrations are merged")

	gotKey, ok, err := ls.electingVrfKeyHash(
		tb.block, musashiBlockEpoch, pool,
	)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, oldKey, gotKey.Bytes())
}

// TestElectingVrfKeyHashDefersFirstEpochRotation pins snapshots captured in the
// genesis epoch (StartSlot == 0), where no parameter-merge boundary has run
// before mark(1) is frozen at the end of epoch 0. Both a genesis pool at slot 0
// and a pool first registered later in epoch 0 must resolve their initial key
// when electing epoch 2 rather than falling back to a later live rotation.
func TestElectingVrfKeyHashDefersFirstEpochRotation(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	initialKey := bytes.Repeat([]byte{0x11}, 32)
	epoch0RotationKey := bytes.Repeat([]byte{0x22}, 32)
	epoch1RotationKey := bytes.Repeat([]byte{0x33}, 32)

	for _, tc := range []struct {
		name        string
		initialSlot uint64
	}{
		{name: "genesis pool at slot 0", initialSlot: 0},
		{name: "pool registered during epoch 0", initialSlot: 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tb := createTestBlock(t, [32]byte{66}, 66, tamperNone)
			tb.block.slot = 2*musashiEpochLength + 10 // epoch 2
			ls, db := newEligibilityTestLedger(t, nonce)
			ls.epochCache = musashiEpochs(0, 3, dijkstra.EraIdDijkstra, nonce)
			ls.publishSnapshotsLocked()

			pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x42}, 28))
			seedPoolRegistrationAtSlotAndIndex(
				t, db, pool[:], initialKey, tc.initialSlot, 0,
			)
			seedPoolRegistrationAtSlotAndIndex(
				t, db, pool[:], epoch0RotationKey, 1_000, 0,
			)
			seedPoolRegistrationAtSlotAndIndex(
				t, db, pool[:], epoch1RotationKey, musashiEpochLength+500, 0,
			)
			// mark(1) is captured at the end of epoch 0 and elects epoch 2.
			seedPoolStakeSnapshotOfTypeAtSlot(
				t, db, 1, models.PoolStakeSnapshotTypeMark, pool[:],
				1_000, 10_000, musashiEpochLength-1,
			)

			epochCache := ls.epochCacheSnapshot()
			snap := ls.resolveElectingSnapshot(tb.block, 2, pool, epochCache)
			cutoff, captured, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
				snap, epochCache,
			)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, uint64(0), cutoff)
			assert.Equal(t, uint64(musashiEpochLength-1), captured)

			gotKey, ok, err := ls.electingVrfKeyHash(tb.block, 2, pool)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, initialKey, gotKey.Bytes())
		})
	}
}

// TestElectingVrfKeyHashFollowsRetireAndReturn covers a pool that retires and
// registers again inside the captured epoch. POOLREAP removed it from
// psStakePools at the boundary into that epoch, so the POOL rule inserts the
// returning registration immediately and the mark snapshot carries its key. A
// further re-registration in the same epoch is deferred past SNAP.
//
// When the retirement has not taken effect by then, the pool never left
// psStakePools: the same registration cancels the retirement and is deferred, so
// the pool stays elected on its first key.
func TestElectingVrfKeyHashFollowsRetireAndReturn(t *testing.T) {
	t.Parallel()

	const (
		capturedEpoch   = 29
		epochStart      = capturedEpoch * musashiEpochLength
		initialSlot     = 334_940
		retirementSlot  = epochStart - 1_000
		returnSlot      = epochStart + 1_000
		reRegisterSlot  = epochStart + 2_000
		lateAppliedSlot = musashiMark30Capture + 100
	)
	initialKey := bytes.Repeat([]byte{0xA1}, 32)
	returnKey := bytes.Repeat([]byte{0xB2}, 32)
	reRegisterKey := bytes.Repeat([]byte{0xC3}, 32)
	closureKey := bytes.Repeat([]byte{0xD4}, 32)

	for _, era := range []struct {
		name string
		id   uint
	}{
		{name: "Conway", id: conway.EraIdConway},
		{name: "Dijkstra", id: dijkstra.EraIdDijkstra},
	} {
		for _, tc := range []struct {
			name          string
			retiringEpoch uint64
			want          []byte
		}{
			{
				name:          "reaped before the captured epoch",
				retiringEpoch: capturedEpoch - 1,
				want:          returnKey,
			},
			{
				name:          "reaped entering the captured epoch",
				retiringEpoch: capturedEpoch,
				want:          returnKey,
			},
			{
				name:          "re-registered before the retirement took effect",
				retiringEpoch: capturedEpoch + 1,
				want:          initialKey,
			},
		} {
			t.Run(era.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()

				nonce := bytes.Repeat([]byte{0x07}, 32)
				tb := createTestBlock(t, [32]byte{67}, 67, tamperNone)
				tb.block.slot = musashiBlockSlot
				ls, db := newEligibilityTestLedger(t, nonce)
				ls.epochCache = musashiEpochs(26, 31, era.id, nonce)
				ls.publishSnapshotsLocked()

				pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
				retiredAt := uint64(retirementSlot)
				if tc.retiringEpoch < capturedEpoch {
					retiredAt -= musashiEpochLength
				}
				seedPoolRegistrationAtSlot(
					t, db, pool[:], initialKey, initialSlot,
				)
				fxRetirePool(t, db, pool[:], tc.retiringEpoch, retiredAt)
				seedPoolRegistrationAtSlot(
					t, db, pool[:], returnKey, returnSlot,
				)
				fxReregisterPool(t, db, &models.PoolRegistration{
					PoolKeyHash: pool[:],
					VrfKeyHash:  reRegisterKey,
					AddedSlot:   reRegisterSlot,
				})
				seedPoolStakeSnapshotOfTypeAtSlot(t, db, 30,
					models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000,
					musashiMark30Capture)

				gotKey, ok, err := ls.electingVrfKeyHash(
					tb.block, musashiBlockEpoch, pool,
				)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, tc.want, gotKey.Bytes())

				// A boundary-crossing Leios closure certified by the first
				// ranking block after the capture executes on the unticked
				// parent ledger before rollover, so a new or reaped pool
				// first registered in that closure enters the mark snapshot.
				closurePool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x22}, 28))
				fxSeed(t, db, LedgerChanges{PoolEvents: []PoolEventChange{{
					Pool: closurePool[:],
					Event: PoolEvent{
						Slot:          lateAppliedSlot,
						EffectiveSlot: musashiMark30Capture,
						Registration: &models.PoolRegistration{
							PoolKeyHash: closurePool[:],
							VrfKeyHash:  closureKey,
							AddedSlot:   lateAppliedSlot,
						},
					},
				}}})
				seedPoolStakeSnapshotOfTypeAtSlot(t, db, 30,
					models.PoolStakeSnapshotTypeMark, closurePool[:], 1_000,
					10_000, musashiMark30Capture)
				gotClosureKey, ok, err := ls.electingVrfKeyHash(
					tb.block, musashiBlockEpoch, closurePool,
				)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, closureKey, gotClosureKey.Bytes(),
					"a boundary-crossing closure registration enters the mark snapshot")
			})
		}
	}
}

// seedPoolRegistrationAtSlot adds one registration to a pool's history. Repeated
// calls accumulate rows, and the pool row keeps the most recently written key --
// the same shape the live registration lookup reads.
func seedPoolRegistrationAtSlot(
	t *testing.T,
	db *database.Database,
	poolKeyHash []byte,
	vrfKeyHash []byte,
	addedSlot uint64,
) {
	seedPoolRegistrationAtSlotAndIndex(
		t, db, poolKeyHash, vrfKeyHash, addedSlot, 0,
	)
}

func seedPoolRegistrationAtSlotAndIndex(
	t *testing.T,
	db *database.Database,
	poolKeyHash []byte,
	vrfKeyHash []byte,
	addedSlot uint64,
	registrationIndex uint,
) {
	t.Helper()
	require.NoError(
		t,
		fxImportPool(
			t,
			db,
			t.Context(),
			nil,
			&models.Pool{PoolKeyHash: poolKeyHash, VrfKeyHash: vrfKeyHash},
			&models.PoolRegistration{
				PoolKeyHash:       poolKeyHash,
				VrfKeyHash:        vrfKeyHash,
				AddedSlot:         addedSlot,
				RegistrationIndex: registrationIndex,
			},
		),
	)
}

// previewEpochs builds an epoch cache with Preview's 86400-slot epochs.
func previewEpochs(from, to uint64, nonce []byte) []models.Epoch {
	const epochLen = 86_400
	epochs := make([]models.Epoch, 0, to-from+1)
	for e := from; e <= to; e++ {
		epochs = append(epochs, models.Epoch{
			EpochId:       e,
			StartSlot:     e * epochLen,
			LengthInSlots: epochLen,
			Nonce:         nonce,
		})
	}
	return epochs
}

// TestElectingVrfKeyHashLagsPoolParamsByOneEpoch is the pre-rotation-key
// regression, built from the rotation that wedged a Preview replay twice.
//
// The pool ran on oldKey, rotated to newKey at slot 3279920 (epoch 37), and
// rotated back at slot 3366753 (epoch 38). The chain elected it on oldKey in
// both epoch 38 and epoch 39.
//
// Binding the key to the live registration wedges epoch 38. Binding it to the
// electing snapshot's capture slot clears epoch 38 but still wedges epoch 39,
// because mark(38) was captured at 3283199 -- after the rotation -- while the
// parameters frozen in it are those in force through the end of epoch 36.
//
// Only the parameter cutoff, the last slot of the epoch preceding the capture,
// resolves oldKey for both epochs.
func TestElectingVrfKeyHashLagsPoolParamsByOneEpoch(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{51}, 51, tamperNone)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = previewEpochs(35, 39, nonce)
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	oldKey := bytes.Repeat([]byte{0xB5}, 32)
	newKey := bytes.Repeat([]byte{0xFA}, 32)

	seedPoolRegistrationAtSlot(t, db, pool[:], oldKey, 2_479_516)
	seedPoolRegistrationAtSlot(t, db, pool[:], newKey, 3_279_920)
	seedPoolRegistrationAtSlot(t, db, pool[:], oldKey, 3_366_753)

	// mark(37) elects epoch 38; mark(38) elects epoch 39.
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_196_799)
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 38,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_283_199)

	for _, tc := range []struct {
		name   string
		epoch  uint64
		cutoff uint64
	}{
		// Capture 3196799 sits in epoch 36, whose start is 3110400.
		{"epoch 38 elected by mark(37)", 38, 3_110_399},
		// Capture 3283199 sits in epoch 37, whose start is 3196800.
		{"epoch 39 elected by mark(38)", 39, 3_196_799},
	} {
		t.Run(tc.name, func(t *testing.T) {
			epochCache := ls.epochCacheSnapshot()
			snap := ls.resolveElectingSnapshot(
				tb.block, tc.epoch, pool, epochCache,
			)
			gotCutoff, _, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
				snap,
				epochCache,
			)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, tc.cutoff, gotCutoff,
				"parameters lag the capture by one epoch")

			gotKey, ok, err := ls.electingVrfKeyHash(tb.block, tc.epoch, pool)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, oldKey, gotKey.Bytes(),
				"the chain elected this pool on the old key in this epoch")
		})
	}

	// The rotation is not ignored forever: once a full epoch has passed since
	// it was merged, the new key is the electing one.
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 39,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_369_599)
	gotKey, ok, err := ls.electingVrfKeyHash(tb.block, 40, pool)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(
		t,
		newKey,
		gotKey.Bytes(),
		"epoch 40 is elected by parameters in force through the end of epoch 37",
	)
}

// TestDijkstraVrfRotationActivatesAfterTheNextFullEpochOnPreview is built from
// the Preview rotation that wedged a node at slot 131944044. Epoch 1525 is the
// network's first Dijkstra epoch. The pool re-registered on a new VRF key inside
// it, after its other registrations, and the chain still elected the pool on
// the earlier key in epoch 1527.
//
// Dijkstra's EPOCH rule runs SNAP before POOLUPDATE, so mark(1526), captured at
// the end of epoch 1525, does not carry the re-registration. mark(1527) is the
// first snapshot that does, and it elects epoch 1528.
func TestDijkstraVrfRotationActivatesAfterTheNextFullEpochOnPreview(
	t *testing.T,
) {
	t.Parallel()

	const (
		firstDijkstraEpoch = 1_525
		initialSlot        = 131_000_000 // epoch 1516
		rotationSlot       = 131_809_840 // epoch 1525
		mark1526Capture    = 131_846_399 // last slot of epoch 1525
		mark1527Capture    = 131_932_799 // last slot of epoch 1526
	)

	for _, header := range []struct {
		name    string
		rotated bool
	}{
		{name: "header carries the pre-rotation key"},
		{name: "header carries the rotated key", rotated: true},
	} {
		t.Run(header.name, func(t *testing.T) {
			t.Parallel()

			tb := createTestBlock(t, [32]byte{65}, 65, tamperNone)
			ls, db := newEligibilityTestLedger(t, tb.epochNonce)
			epochs := previewEpochs(1_515, 1_528, tb.epochNonce)
			for i := range epochs {
				epochs[i].EraId = conway.EraIdConway
				if epochs[i].EpochId >= firstDijkstraEpoch {
					epochs[i].EraId = dijkstra.EraIdDijkstra
				}
			}
			ls.epochCache = epochs
			ls.publishSnapshotsLocked()

			headerVrfKey, ok, err := headerVrfKeyFromBodyCbor(
				tb.block.Header(),
			)
			require.NoError(t, err)
			require.True(t, ok)
			headerKey := lcommon.Blake2b256Hash(headerVrfKey).Bytes()
			preRotationKey, rotatedKey := headerKey, bytes.Repeat(
				[]byte{0x44}, 32,
			)
			if header.rotated {
				preRotationKey, rotatedKey = rotatedKey, preRotationKey
			}

			pool := lcommon.PoolKeyHash(tb.block.IssuerVkey().Hash())
			seedPoolRegistrationAtSlot(
				t, db, pool[:], preRotationKey, initialSlot,
			)
			seedPoolRegistrationAtSlot(
				t, db, pool[:], rotatedKey, rotationSlot,
			)
			seedPoolStakeSnapshotOfTypeAtSlot(t, db, 1_526,
				models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000,
				mark1526Capture)
			seedPoolStakeSnapshotOfTypeAtSlot(t, db, 1_527,
				models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000,
				mark1527Capture)

			for _, tc := range []struct {
				epoch    uint64
				slot     uint64
				cutoff   uint64
				captured uint64
				key      []byte
				accepted bool
			}{
				{
					epoch:    1_527,
					slot:     131_944_044,
					cutoff:   131_759_999,
					captured: mark1526Capture,
					key:      preRotationKey,
					accepted: !header.rotated,
				},
				{
					epoch:    1_528,
					slot:     132_020_000,
					cutoff:   mark1526Capture,
					captured: mark1527Capture,
					key:      rotatedKey,
					accepted: header.rotated,
				},
			} {
				tb.block.slot = tc.slot
				require.Equal(t, tc.epoch, blockEpochId(t, ls, tb.block))
				epochCache := ls.epochCacheSnapshot()
				snap := ls.resolveElectingSnapshot(
					tb.block, tc.epoch, pool, epochCache,
				)

				cutoff, captured, ok, err :=
					ls.electingPoolParamsCutoffSlotFromSnapshot(
						snap, epochCache,
					)
				require.NoError(t, err)
				require.True(t, ok)
				assert.Equal(t, tc.cutoff, cutoff,
					"parameter cutoff electing epoch %d", tc.epoch)
				assert.Equal(t, tc.captured, captured)

				gotKey, ok, err := ls.electingVrfKeyHashFromSnapshotWithContext(
					t.Context(), pool, epochCache, snap,
				)
				require.NoError(t, err)
				require.True(t, ok)
				assert.Equal(t, tc.key, gotKey.Bytes(),
					"VRF key electing epoch %d", tc.epoch)

				err = ls.verifyRegisteredVrfKeyFromSnapshot(
					t.Context(), tb.block, epochCache, snap,
				)
				if tc.accepted {
					assert.NoError(t, err, "header in epoch %d", tc.epoch)
				} else {
					assert.ErrorContains(t, err,
						"does not match registered VRF key",
						"header in epoch %d", tc.epoch)
				}
			}
		})
	}
}

// blockEpochId resolves the epoch a block falls in, the way
// header verification resolves it before calling verifyRegisteredVrfKey.
// Tests use it rather than a literal so they keep matching the harness's epoch
// cache if that changes.
func blockEpochId(
	t *testing.T,
	ls *LedgerState,
	block gledger.Block,
) uint64 {
	t.Helper()
	epoch, err := ls.epochForSlot(block.SlotNumber())
	require.NoError(t, err)
	return epoch.EpochId
}

// TestElectingVrfKeyHashResolvesTheEarlierKeyWhenAReRegistrationFollowsTheCutoff
// pins the resolved key rather than the cutoff, for the case the cutoff exists
// to handle: a pool with an earlier registration whose re-registration lands
// after the parameter cutoff must elect on the earlier key.
//
// cardano-ledger routes a re-registration through psFutureStakePoolParams,
// which POOLREAP merges only after SNAP has run, so the snapshot still carries
// the parameters in force before it.
//
// Three registrations, not two, so the assertion distinguishes which
// registration was selected: the LATEST before the captured epoch, cutoffKey,
// rather than the pool's EARLIEST, originalKey. With only one registration
// before the captured epoch those coincide, so either selection would pass.
func TestElectingVrfKeyHashResolvesTheEarlierKeyWhenAReRegistrationFollowsTheCutoff(
	t *testing.T,
) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{51}, 51, tamperNone)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = previewEpochs(35, 39, nonce)
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	originalKey := bytes.Repeat([]byte{0xC3}, 32)
	cutoffKey := bytes.Repeat([]byte{0xB5}, 32)
	rotatedKey := bytes.Repeat([]byte{0xFA}, 32)

	// Cutoff for epoch 38 is 3110399, capture is 3196799. The first two
	// registrations precede the cutoff; the re-registration falls between the
	// cutoff and the capture.
	seedPoolRegistrationAtSlot(t, db, pool[:], originalKey, 2_479_516)
	seedPoolRegistrationAtSlot(t, db, pool[:], cutoffKey, 3_000_000)
	seedPoolRegistrationAtSlot(t, db, pool[:], rotatedKey, 3_150_000)
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_196_799)

	got, ok, err := ls.electingVrfKeyHash(tb.block, 38, pool)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t,
		lcommon.NewBlake2b256(cutoffKey), got,
		"the re-registration was deferred past SNAP, so the snapshot "+
			"carries the key in force at the parameter cutoff",
	)
	assert.NotEqual(t,
		lcommon.NewBlake2b256(rotatedKey), got,
		"resolving the latest registration at or before the capture would "+
			"pick the deferred key and reject a canonical block",
	)
	assert.NotEqual(t,
		lcommon.NewBlake2b256(originalKey), got,
		"the first-registration fallback must not answer when a "+
			"registration is in force at the cutoff",
	)
}

// TestElectingPoolParamsCutoffSlotUsesTheSuppliedEpochCache pins that the
// cutoff path resolves the Mithril trust boundary against the epoch cache it
// was handed, not against whatever cache is live when it runs.
//
// verifyBlockHeaderStateWithCache pins one immutable cache and threads it
// through so the VRF key and the stake eligibility check cannot be answered
// from different snapshot generations. shouldUseImportedActivePoolDistribution
// selects which snapshot elects the block, so a second, unpinned read there
// reopens the gap the pinning exists to close.
//
// The two caches disagree by construction: the live one starts at epoch 38 and
// cannot place the Mithril boundary at all, so reading it fails the lookup
// outright rather than returning a merely different answer.
func TestElectingPoolParamsCutoffSlotUsesTheSuppliedEpochCache(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{53}, 53, tamperNone)
	tb.block.slot = 3_400_000
	ls, db := newEligibilityTestLedger(t, nonce)

	// Live cache: epochs 38-39 only. The Mithril boundary predates it.
	ls.epochCache = previewEpochs(38, 39, nonce)
	ls.mithrilLedgerSlot = 3_150_000
	ls.publishSnapshotsLocked()

	// Supplied cache: epochs 35-39, which does place the boundary.
	supplied := previewEpochs(35, 39, nonce)

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_196_799)

	snap := ls.resolveElectingSnapshot(tb.block, 38, pool, supplied)
	cutoff, captured, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
		snap, supplied,
	)
	require.NoError(t, err,
		"the boundary must be resolved against the supplied cache")
	require.True(t, ok)
	assert.Equal(t, uint64(3_110_399), cutoff)
	assert.Equal(t, uint64(3_196_799), captured)
}

// TestLeaderEligibilityStakeUsesTheSuppliedEpochCache is the other half of the
// same pairing: the stake side must select its snapshot from the same cache
// the VRF key side used, or the two can disagree about whether the imported
// active distribution elects this block.
//
// Only the active snapshot is seeded. Selecting the mark snapshot instead --
// which is what resolving the boundary against the live cache produces here --
// finds nothing and rejects.
func TestLeaderEligibilityStakeUsesTheSuppliedEpochCache(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{54}, 54, tamperNone)
	tb.block.slot = 3_400_000
	ls, db := newEligibilityTestLedger(t, nonce)

	// Live cache places the Mithril boundary in epoch 39, so epoch 38 would
	// not be the imported epoch and the mark snapshot would be selected.
	ls.epochCache = previewEpochs(38, 39, nonce)
	ls.mithrilLedgerSlot = 3_370_000
	ls.publishSnapshotsLocked()

	// Supplied cache places the same boundary in epoch 38, the epoch under
	// verification, so the imported active distribution is the electing one.
	supplied := []models.Epoch{
		{
			EpochId:       38,
			StartSlot:     3_283_200,
			LengthInSlots: 172_800,
			Nonce:         nonce,
		},
	}

	pool := lcommon.PoolKeyHash(tb.block.IssuerVkey().Hash())
	seedPoolStakeSnapshotOfType(t, db, 38,
		models.PoolStakeSnapshotTypeActive, pool[:], 1_000, 10_000)

	poolStake, totalStake, snapshotEpoch, snapshotType, skip, err :=
		ls.leaderEligibilityStakeFromSnapshot(
			tb.block, 38, pool,
			ls.resolveElectingSnapshot(tb.block, 38, pool, supplied),
		)
	require.NoError(t, err,
		"the electing snapshot must be selected from the supplied cache")
	assert.False(t, skip)
	assert.Equal(t, models.PoolStakeSnapshotTypeActive, snapshotType)
	assert.Equal(t, uint64(38), snapshotEpoch)
	assert.Equal(t, uint64(1_000), poolStake)
	assert.Equal(t, uint64(10_000), totalStake)
}

// TestLeaderEligibilityStakeSkipDecisionUsesTheSuppliedEpochCache completes the
// pairing. The mark-snapshot check decides whether to bypass the
// leader-eligibility threshold for a snapshot reconstructed after its own
// boundary. It previously read the mutable epoch cache directly, introducing
// another cache generation into the decision.
//
// A bypass is the most consequential of the three decisions in this path: it
// admits a block whose stake eligibility nothing checked. It must be taken
// against the same cache as the VRF key it is paired with.
//
// The two caches place epoch 38's start on either side of the capture, so they
// disagree on the bypass: the supplied cache starts epoch 38 after the capture
// and must not skip, while the live cache starts it before and would.
func TestLeaderEligibilityStakeSkipDecisionUsesTheSuppliedEpochCache(
	t *testing.T,
) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{55}, 55, tamperNone)
	tb.block.slot = 3_400_000
	ls, db := newEligibilityTestLedger(t, nonce)

	// Live cache: epoch 38 starts at 3_283_200, before the capture below, so
	// the bypass would fire.
	ls.epochCache = previewEpochs(38, 39, nonce)
	ls.mithrilLedgerSlot = 3_000_000
	ls.publishSnapshotsLocked()

	// Supplied cache: epoch 38 starts after the capture, so the mark row was
	// not reconstructed past its boundary and eligibility must be evaluated.
	supplied := []models.Epoch{
		{
			EpochId:       36,
			StartSlot:     2_900_000,
			LengthInSlots: 200_000,
			Nonce:         nonce,
		},
		{
			EpochId:       37,
			StartSlot:     3_100_000,
			LengthInSlots: 200_000,
			Nonce:         nonce,
		},
		{
			EpochId:       38,
			StartSlot:     3_300_000,
			LengthInSlots: 200_000,
			Nonce:         nonce,
		},
	}

	pool := lcommon.PoolKeyHash(tb.block.IssuerVkey().Hash())
	other := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x21}, 28))
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 38,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 0, 3_290_000)
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 38,
		models.PoolStakeSnapshotTypeMark, other[:], 9_000, 0, 3_290_000)

	poolStake, totalStake, _, _, skip, err :=
		ls.leaderEligibilityStakeFromSnapshot(
			tb.block, 39, pool,
			ls.resolveElectingSnapshot(tb.block, 39, pool, supplied),
		)
	require.NoError(t, err)
	assert.False(t, skip,
		"the bypass must be decided on the supplied cache, which places the "+
			"capture before epoch 38 rather than inside it")
	assert.Equal(t, uint64(1_000), poolStake)
	assert.Equal(t, uint64(10_000), totalStake,
		"not skipping means the threshold's denominator is actually read")
}

// TestElectingVrfKeyHashUsesFrozenMithrilSnapshotKey is the Mithril rotation
// regression: the current pool registration at the import anchor can carry a
// newer key than the certified snapshot that elected the block.
//
// A Mithril snapshot import writes the pool's live-at-anchor registration
// (ImportPool) -- it never replays the certificate history that produced it
// -- so seedPoolRegistrationAtSlot here models exactly one such bootstrap
// row, at anchor slot 3_200_000: after mark(37)'s capture (3_196_799) and
// cutoff (3_110_399), which elect epoch 38. ls.mithrilLedgerSlot is set to
// the same anchor, the way LedgerState restores it from the persisted
// mithril_ledger_slot sync-state key at startup.
//
// The imported snapshot is the reference implementation's PoolDistr, whose
// IndividualPoolStake freezes the VRF key with the stake distribution.
func TestElectingVrfKeyHashUsesFrozenMithrilSnapshotKey(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{56}, 56, tamperNone)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = previewEpochs(35, 39, nonce)

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	electedKey := bytes.Repeat([]byte{0xA4}, 32)
	currentKey := bytes.Repeat([]byte{0xB5}, 32)

	// The bootstrap's only registration row for this pool: no history below
	// it, matching a Mithril import that never saw the pool's real,
	// pre-anchor registration certificate.
	const anchorSlot = 3_200_000
	seedPoolRegistrationAtSlot(t, db, pool[:], currentKey, anchorSlot)
	ls.mithrilLedgerSlot = anchorSlot
	ls.publishSnapshotsLocked()

	// mark(37) elects epoch 38. Its capture (3_196_799) and the resulting
	// parameter cutoff (3_110_399, the last slot of epoch 36) both precede
	// the anchor, reproducing the reported gap.
	seedPoolStakeSnapshotWithVrfKeyAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], electedKey,
		1_000, 10_000, 3_196_799)

	epochCache := ls.epochCacheSnapshot()
	snap := ls.resolveElectingSnapshot(
		tb.block, 38, pool, epochCache,
	)
	cutoff, captured, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
		snap, epochCache,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.Less(t, cutoff, uint64(anchorSlot),
		"the fixture must reproduce the reported gap: cutoff below the anchor")
	require.Less(t, captured, uint64(anchorSlot),
		"the fixture must reproduce the reported gap: capture below the anchor")

	gotKey, ok, err := ls.electingVrfKeyHash(tb.block, 38, pool)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, electedKey, gotKey.Bytes())
}

func TestElectingVrfKeyHashDoesNotGuessForLegacyMithrilSnapshot(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{61}, 61, tamperNone)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = previewEpochs(35, 39, nonce)

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	currentKey := bytes.Repeat([]byte{0xB5}, 32)
	const anchorSlot = 3_200_000
	seedPoolRegistrationAtSlot(t, db, pool[:], currentKey, anchorSlot)
	ls.mithrilLedgerSlot = anchorSlot
	ls.publishSnapshotsLocked()

	// A row created before frozen VRF keys were persisted cannot establish
	// whether the anchor registration rotated after this snapshot elected.
	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_196_799)

	_, _, err := ls.electingVrfKeyHash(tb.block, 38, pool)
	require.Error(t, err)
	assert.ErrorIs(t, err, errVrfKeyRegistrationHistoryUnavailable)
}

// TestElectingVrfKeyHashUsesCurrentImportedParamsBeforePromotion is the
// unchanged-key control: a snapshot frozen with the current key still resolves
// that key when a future registration is staged at the same anchor.
func TestElectingVrfKeyHashUsesCurrentImportedParamsBeforePromotion(
	t *testing.T,
) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{59}, 59, tamperNone)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = previewEpochs(35, 39, nonce)

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	currentKey := bytes.Repeat([]byte{0xB5}, 32)
	futureKey := bytes.Repeat([]byte{0xC6}, 32)
	const anchorSlot = 3_200_000
	seedPoolRegistrationAtSlotAndIndex(
		t, db, pool[:], currentKey, anchorSlot, 0,
	)
	seedPoolRegistrationAtSlotAndIndex(
		t, db, pool[:], futureKey, anchorSlot, 1,
	)
	ls.mithrilLedgerSlot = anchorSlot
	ls.publishSnapshotsLocked()

	seedPoolStakeSnapshotWithVrfKeyAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], currentKey,
		1_000, 10_000, 3_196_799)

	gotKey, ok, err := ls.electingVrfKeyHash(tb.block, 38, pool)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, currentKey, gotKey.Bytes())
}

func TestElectingVrfKeyHashDefersImportedRotationInDijkstra(t *testing.T) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = musashiEpochs(29, 34, dijkstra.EraIdDijkstra, nonce)
	const anchorSlot = 31*musashiEpochLength + 100
	ls.mithrilLedgerSlot = anchorSlot
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	currentKey := bytes.Repeat([]byte{0xB5}, 32)
	futureKey := bytes.Repeat([]byte{0xC6}, 32)
	seedPoolRegistrationAtSlotAndIndex(
		t, db, pool[:], currentKey, anchorSlot, 0,
	)
	seedPoolRegistrationAtSlotAndIndex(
		t, db, pool[:], futureKey, anchorSlot, 1,
	)
	seedPoolStakeSnapshotWithVrfKeyAtSlot(t, db, 31,
		models.PoolStakeSnapshotTypeActive, pool[:], currentKey, 1_000, 10_000,
		anchorSlot)
	tb := createTestBlock(t, [32]byte{60}, 60, tamperNone)
	tb.block.slot = anchorSlot + 1
	epochCache := ls.epochCacheSnapshot()
	snap := ls.resolveElectingSnapshot(
		tb.block, 31, pool, epochCache,
	)
	cutoff, captured, ok, err := ls.electingPoolParamsCutoffSlotFromSnapshot(
		snap, epochCache,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(31*musashiEpochLength-1), cutoff)
	require.Equal(t, uint64(anchorSlot), captured)
	gotKey, ok, err := ls.electingVrfKeyHash(tb.block, 31, pool)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, currentKey, gotKey.Bytes())

	// The boundary into epoch 32 promotes the staged registration after
	// Dijkstra's SNAP, so mark(32) still carries the current key and mark(33)
	// is the first snapshot with the rotated one.
	seedPoolStakeSnapshotWithVrfKeyAtSlot(t, db, 32,
		models.PoolStakeSnapshotTypeMark, pool[:], currentKey, 1_000, 10_000,
		32*musashiEpochLength-1)
	seedPoolStakeSnapshotWithVrfKeyAtSlot(t, db, 33,
		models.PoolStakeSnapshotTypeMark, pool[:], futureKey, 1_000, 10_000,
		33*musashiEpochLength-1)
	for _, tc := range []struct {
		epoch uint64
		key   []byte
	}{
		{epoch: 33, key: currentKey},
		{epoch: 34, key: futureKey},
	} {
		tb.block.slot = tc.epoch*musashiEpochLength + 1
		gotKey, ok, err = ls.electingVrfKeyHash(tb.block, tc.epoch, pool)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, tc.key, gotKey.Bytes(), "epoch %d", tc.epoch)
	}
}

// TestElectingVrfKeyHashStillRejectsAPoolWithNoRegistrationAtAll pins the
// boundary the Mithril-anchor fix must not erase: on a Mithril-bootstrapped
// node, a
// pool with no registration row at all still raises
// errVrfKeyRegistrationHistoryUnavailable rather than silently resolving.
func TestElectingVrfKeyHashStillRejectsAPoolWithNoRegistrationAtAll(
	t *testing.T,
) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{57}, 57, tamperNone)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = previewEpochs(35, 39, nonce)
	ls.mithrilLedgerSlot = 3_200_000
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	// No seedPoolRegistrationAtSlot call: this pool has no registration row
	// anywhere in the database.

	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_196_799)

	_, _, err := ls.electingVrfKeyHash(tb.block, 38, pool)
	require.Error(t, err)
	assert.True(t,
		errors.Is(err, errVrfKeyRegistrationHistoryUnavailable),
		"a pool with no registration history at all must still be rejected: "+
			"got %v",
		err,
	)
}

// TestElectingVrfKeyHashDoesNotFallBackWithoutAMithrilBoundary pins the other
// half of the boundary: on a node with no Mithril bootstrap
// (mithrilLedgerSlot == 0, e.g. a genesis sync), a missing-history gap must
// still hard-reject even though the pool has a resolvable live registration.
// This is the guarantee the fix must not erase: falling back to the
// live registration whenever history merely looks incomplete reintroduces
// the VRF-rotation wedge that issue fixed. The fallback here fires only when
// mithrilLedgerSlot pins a bootstrap boundary that explains the gap.
func TestElectingVrfKeyHashDoesNotFallBackWithoutAMithrilBoundary(
	t *testing.T,
) {
	t.Parallel()

	nonce := bytes.Repeat([]byte{0x07}, 32)
	tb := createTestBlock(t, [32]byte{58}, 58, tamperNone)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = previewEpochs(35, 39, nonce)
	// mithrilLedgerSlot left at its zero value: no Mithril bootstrap.
	ls.publishSnapshotsLocked()

	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	vrfKey := bytes.Repeat([]byte{0xB5}, 32)

	// A live, resolvable registration exists, but only after both the
	// cutoff and the capture -- the same "both lookups miss" shape as the
	// bootstrap gap, reached here by a certificate genuinely arriving late
	// rather than by an import never seeing one at all.
	seedPoolRegistrationAtSlot(t, db, pool[:], vrfKey, 3_300_000)

	seedPoolStakeSnapshotOfTypeAtSlot(t, db, 37,
		models.PoolStakeSnapshotTypeMark, pool[:], 1_000, 10_000, 3_196_799)

	_, _, err := ls.electingVrfKeyHash(tb.block, 38, pool)
	require.Error(t, err,
		"without a Mithril boundary, a history gap must hard-reject rather "+
			"than fall back to the pool's live (later) registration")
	assert.True(t,
		errors.Is(err, errVrfKeyRegistrationHistoryUnavailable),
		"got %v", err,
	)
}

func TestStartupVrfKeyUsesEpochEffectiveRegistration(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		currentSlot uint64
		futureIndex uint
	}{
		{name: "imported", currentSlot: 31*musashiEpochLength + 100, futureIndex: 1},
		{name: "registered before epoch", currentSlot: 31*musashiEpochLength - 100},
		{name: "first registration in epoch", currentSlot: 31*musashiEpochLength + 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			nonce := bytes.Repeat([]byte{0x07}, 32)
			ls, db := newEligibilityTestLedger(t, nonce)
			ls.epochCache = musashiEpochs(29, 33, dijkstra.EraIdDijkstra, nonce)
			const anchorSlot = 31*musashiEpochLength + 100
			ls.currentTip.Point.Slot = anchorSlot
			ls.publishSnapshotsLocked()
			pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
			currentKey := bytes.Repeat([]byte{0xB5}, 32)
			futureKey := bytes.Repeat([]byte{0xC6}, 32)
			seedPoolRegistrationAtSlotAndIndex(
				t, db, pool[:], currentKey, tc.currentSlot, 0,
			)
			fxReregisterPool(t, db, &models.PoolRegistration{
				PoolKeyHash:       pool[:],
				VrfKeyHash:        futureKey,
				AddedSlot:         anchorSlot,
				RegistrationIndex: tc.futureIndex,
			})
			got, found, err := ls.PoolRegistrationVRFKeyHash([28]byte(pool))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, currentKey, got[:])

			ls.currentTip.Point.Slot = 32*musashiEpochLength + 1
			ls.publishSnapshotsLocked()
			got, found, err = ls.PoolRegistrationVRFKeyHash([28]byte(pool))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, futureKey, got[:])
		})
	}
}

func TestStartupVrfKeyRequiresEpochForRegisteredPool(t *testing.T) {
	t.Parallel()
	ls, db := newEligibilityTestLedger(t, bytes.Repeat([]byte{0x07}, 32))
	ls.epochCache = nil
	ls.currentTip.Point.Slot = 100
	ls.publishSnapshotsLocked()
	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	_, found, err := ls.PoolRegistrationVRFKeyHash([28]byte(pool))
	require.NoError(t, err)
	require.False(t, found)

	seedPoolRegistrationAtSlot(
		t,
		db,
		pool[:],
		bytes.Repeat([]byte{0xB5}, 32),
		50,
	)
	_, found, err = ls.PoolRegistrationVRFKeyHash([28]byte(pool))
	require.Error(t, err)
	require.False(t, found)
}

func TestStartupVrfKeyRetirementUsesAppliedTip(t *testing.T) {
	t.Parallel()
	nonce := bytes.Repeat([]byte{0x07}, 32)
	ls, db := newEligibilityTestLedger(t, nonce)
	ls.epochCache = musashiEpochs(29, 33, dijkstra.EraIdDijkstra, nonce)
	const tipSlot = 31*musashiEpochLength + 100
	ls.currentTip.Point.Slot = tipSlot
	ls.publishSnapshotsLocked()
	pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
	key := bytes.Repeat([]byte{0xB5}, 32)
	seedPoolRegistrationAtSlot(t, db, pool[:], key, tipSlot-50)
	fxRetirePool(t, db, pool[:], 32, tipSlot+1)
	require.NoError(t, seedDB(t, db).SetEpoch(
		32*musashiEpochLength, 32, nil, nil, nil, nil,
		dijkstra.EraIdDijkstra, 1, musashiEpochLength, nil,
	))
	databaseTip := ls.Tip()
	databaseTip.Point.Slot = 32*musashiEpochLength + 1
	require.NoError(t, db.SetTip(databaseTip, nil))
	got, found, err := ls.PoolRegistrationVRFKeyHash([28]byte(pool))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, key, got[:])

	ls.currentTip.Point.Slot = 32*musashiEpochLength + 1
	ls.publishSnapshotsLocked()
	_, found, err = ls.PoolRegistrationVRFKeyHash([28]byte(pool))
	require.NoError(t, err)
	require.False(t, found)
}

func TestStartupVrfKeyUsesElectingSnapshot(t *testing.T) {
	t.Parallel()
	for _, era := range []uint{conway.EraIdConway, dijkstra.EraIdDijkstra} {
		t.Run(fmt.Sprintf("era %d", era), func(t *testing.T) {
			t.Parallel()
			nonce := bytes.Repeat([]byte{0x07}, 32)
			ls, db := newEligibilityTestLedger(t, nonce)
			ls.epochCache = musashiEpochs(29, 34, era, nonce)
			const anchor = 31*musashiEpochLength + 100
			ls.mithrilLedgerSlot = anchor
			pool := lcommon.PoolKeyHash(bytes.Repeat([]byte{0x11}, 28))
			currentKey := bytes.Repeat([]byte{0xB5}, 32)
			futureKey := bytes.Repeat([]byte{0xC6}, 32)
			seedPoolRegistrationAtSlotAndIndex(
				t,
				db,
				pool[:],
				currentKey,
				anchor,
				0,
			)
			seedPoolRegistrationAtSlotAndIndex(
				t,
				db,
				pool[:],
				futureKey,
				anchor,
				1,
			)
			seedPoolStakeSnapshotWithVrfKeyAtSlot(
				t,
				db,
				31,
				models.PoolStakeSnapshotTypeActive,
				pool[:],
				currentKey,
				1,
				1,
				anchor,
			)
			for _, epoch := range []uint64{31, 32, 33} {
				snapshotKey := currentKey
				if epoch >= 33 {
					snapshotKey = futureKey
				}
				seedPoolStakeSnapshotWithVrfKeyAtSlot(
					t,
					db,
					epoch,
					models.PoolStakeSnapshotTypeMark,
					pool[:],
					snapshotKey,
					1,
					1,
					epoch*musashiEpochLength-1,
				)
			}
			for _, slot := range []uint64{anchor, anchor + 1, 32*musashiEpochLength + 1, 33*musashiEpochLength + 1, 34*musashiEpochLength + 1} {
				ls.currentTip.Point.Slot = slot
				ls.publishSnapshotsLocked()
				want := currentKey
				if slot >= 34*musashiEpochLength {
					want = futureKey
				}
				got, found, err := ls.PoolRegistrationVRFKeyHash([28]byte(pool))
				require.NoError(t, err, "slot %d", slot)
				require.True(t, found, "slot %d", slot)
				require.Equal(t, want, got[:], "slot %d", slot)
			}
		})
	}
}
