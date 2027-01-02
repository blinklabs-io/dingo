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
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// forkTestBlock is a valid header at a slot late enough for a fork
// intersection and an earlier registration to precede it.
func forkTestBlock(t *testing.T, seed byte) *testBlockResult {
	t.Helper()
	return createTestBlockWithNonceAtSlots(
		t, [32]byte{seed}, bytes.Repeat([]byte{seed}, 32), 50, 400,
		make([]byte, lcommon.Blake2b256Size), tamperNone,
	)
}

// forkIntersectionBefore is a fork intersection one slot before slot.
func forkIntersectionBefore(t *testing.T, slot uint64) ocommon.Point {
	t.Helper()
	require.Greater(t, slot, uint64(1),
		"the fixture needs a registration slot before the intersection")
	return ocommon.NewPoint(slot-1, bytes.Repeat([]byte{0x5e}, 32))
}

// The selected chain re-keys the producer's pool after a fork diverged. The
// fork header is still bound to the key registered at the intersection, and
// the selected chain's later key does not authorize it.
func TestForkHeaderRegisteredVrfKeyIsReadAtIntersection(t *testing.T) {
	t.Parallel()

	block := forkTestBlock(t, 0x7c)
	ls, db := newPoolVrfHeaderLedger(t, block)
	intersection := forkIntersectionBefore(t, block.block.SlotNumber())
	pool := block.block.IssuerVkey().Hash()
	seedPoolRegistrationAtSlot(
		t, db, pool[:], bytes.Repeat([]byte{0x6d}, 32),
		intersection.Slot+1,
	)

	err := ls.verifyBlockHeaderStateWithCache(
		t.Context(), block.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.ErrorContains(t, err, "does not match registered VRF key",
		"the selected chain holds the pool to its re-keyed VRF key")

	require.NoError(t, ls.verifySelectedBlockHeaderStateWithCache(
		t.Context(), block.block, 5, ls.epochCacheSnapshot(),
		block.epochNonce, intersection,
	))
}

// A pool the selected chain registers only after a fork diverged has no
// registration on the fork, so the fork header is not authorized by it.
func TestForkHeaderPoolRegisteredAfterIntersectionIsUnknown(t *testing.T) {
	t.Parallel()

	block := forkTestBlock(t, 0x7d)
	ls, db := newEligibilityTestLedger(t, block.epochNonce)
	intersection := forkIntersectionBefore(t, block.block.SlotNumber())
	pool := block.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(block.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	seedPoolRegistrationAtSlot(
		t, db, pool[:], lcommon.Blake2b256Hash(vrfKey).Bytes(),
		intersection.Slot+1,
	)
	seedPoolStakeSnapshot(t, db, 4, pool[:], 1_000_000_000)

	require.NoError(t, ls.verifyBlockHeaderStateWithCache(
		t.Context(), block.block, 5, ls.epochCacheSnapshot(), false,
	))

	err = ls.verifySelectedBlockHeaderStateWithCache(
		t.Context(), block.block, 5, ls.epochCacheSnapshot(),
		block.epochNonce, intersection,
	)
	require.ErrorIs(t, err, models.ErrPoolNotFound)
}

// The selected chain re-delegates a genesis key one slot after a fork
// diverged, and the delegation is in force at the fork header's slot, which is
// past the fork's forecast horizon. The header is deferred rather than judged
// against the selected chain's delegation. A fork that diverged at the
// delegation's slot shares it, has the header inside its horizon, and is
// judged by it.
func TestForkHeaderPastForecastHorizonIsDeferred(t *testing.T) {
	t.Parallel()

	tb := createTestBlockWithNonceAtSlots(
		t, [32]byte{0x7e}, bytes.Repeat([]byte{0x3c}, 32), 3_000, 3_400,
		make([]byte, lcommon.Blake2b256Size), tamperNone,
	)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	issuer := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(issuer.Bytes()),
		hex.EncodeToString(lcommon.Blake2b256Hash(vrfKey).Bytes()),
	)
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	setTestLedgerTip(ls, ochainsync.Tip{
		Point: ocommon.NewPoint(
			tb.block.SlotNumber(), bytes.Repeat([]byte{0x62}, 32),
		),
		BlockNumber: 10,
	})
	ls.publishSnapshotsLocked()
	window, err := eras.StabilityWindowForEra(
		ls.config.CardanoNodeConfig, eras.ShelleyEraDesc.Id,
	)
	require.NoError(t, err)
	slot := tb.block.SlotNumber()
	require.Greater(t, slot, window+1)
	beyond := ocommon.NewPoint(slot-window-1, bytes.Repeat([]byte{0x5f}, 32))
	within := ocommon.NewPoint(slot-window, bytes.Repeat([]byte{0x60}, 32))
	fxGenesisDelegation(t, db, models.GenesisDelegation{
		GenesisHash:         bytes.Repeat([]byte{0x11}, lcommon.Blake2b224Size),
		GenesisDelegateHash: bytes.Repeat([]byte{0xaa}, lcommon.Blake2b224Size),
		VrfKeyHash:          bytes.Repeat([]byte{0xbb}, lcommon.Blake2b256Size),
		AddedSlot:           beyond.Slot + 1,
	})

	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.ErrorContains(t, err, "genesis overlay slot assigned to delegate",
		"the selected chain's delegation is in force at the header's slot")

	err = ls.verifySelectedBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(),
		tb.epochNonce, beyond,
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.ErrorContains(t, err, "forecast horizon")

	err = ls.verifySelectedBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(),
		tb.epochNonce, within,
	)
	require.ErrorContains(t, err, "genesis overlay slot assigned to delegate",
		"a fork that shares the delegation is judged by it")
	require.False(t, IsHeaderVerificationDeferred(err))
}

// A fork header from an epoch before the selected chain's tip is held to its
// own epoch's block size limits, not to the larger ones the selected chain
// enacted afterwards.
func TestForkHeaderSizeLimitsUseHeaderEpochParameters(t *testing.T) {
	t.Parallel()

	const headerSize = 600
	tb := forkTestBlock(t, 0x7f)
	tb.block.header.SetCbor(make([]byte, headerSize))
	ls := sizeLimitLedger(t, tb, 1_000_000, 1_000_000)
	ls.epochCache[0].LengthInSlots = 1_000
	next := models.Epoch{
		EpochId:       6,
		StartSlot:     1_000,
		SlotLength:    1_000,
		LengthInSlots: 1_000,
		EraId:         eras.ShelleyEraDesc.Id,
		Nonce:         tb.epochNonce,
	}
	ls.epochCache = append(ls.epochCache, next)
	ls.currentEpoch = next
	setTestLedgerTip(ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(1_500, bytes.Repeat([]byte{0x61}, 32)),
		BlockNumber: 10,
	})
	encoded, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		MaxBlockBodySize:   1023,
		MaxBlockHeaderSize: 1_000,
	})
	require.NoError(t, err)
	require.NoError(t, seedDB(t, ls.db).SetPParams(
		encoded, 0, 5, eras.ShelleyEraDesc.Id, nil,
	))
	ls.publishSnapshotsLocked()

	require.NoError(t, ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	), "the selected chain's current limits admit the header")

	err = ls.verifySelectedBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), tb.epochNonce,
		forkIntersectionBefore(t, tb.block.SlotNumber()),
	)
	require.ErrorContains(t, err, "maxBlockBodySize")
	require.False(t, IsHeaderVerificationDeferred(err))
}

// A fork header's size limits come from the epoch cache the caller captured,
// not from a snapshot published after it: here the published cache no
// longer describes the header's epoch, and the captured one still holds it
// to that epoch's smaller limits.
func TestForkHeaderSizeLimitsUseCapturedEpochCache(t *testing.T) {
	t.Parallel()

	const headerSize = 600
	tb := forkTestBlock(t, 0x80)
	tb.block.header.SetCbor(make([]byte, headerSize))
	ls := sizeLimitLedger(t, tb, 1_000_000, 1_000_000)
	ls.epochCache[0].LengthInSlots = 1_000
	next := models.Epoch{
		EpochId:       6,
		StartSlot:     1_000,
		SlotLength:    1_000,
		LengthInSlots: 1_000,
		EraId:         eras.ShelleyEraDesc.Id,
		Nonce:         tb.epochNonce,
	}
	ls.epochCache = append(ls.epochCache, next)
	ls.currentEpoch = next
	setTestLedgerTip(ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(1_500, bytes.Repeat([]byte{0x62}, 32)),
		BlockNumber: 10,
	})
	encoded, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		MaxBlockBodySize:   1023,
		MaxBlockHeaderSize: 1_000,
	})
	require.NoError(t, err)
	require.NoError(t, seedDB(t, ls.db).SetPParams(
		encoded, 0, 5, eras.ShelleyEraDesc.Id, nil,
	))
	ls.publishSnapshotsLocked()
	captured := ls.epochCacheSnapshot()
	ls.epochCache = []models.Epoch{next}
	ls.publishSnapshotsLocked()

	err = ls.verifySelectedBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, captured, tb.epochNonce,
		forkIntersectionBefore(t, tb.block.SlotNumber()),
	)
	require.ErrorContains(t, err, "maxBlockBodySize")
	require.False(t, IsHeaderVerificationDeferred(err))
}

// Installing a candidate keeps the admission verdict its headers carry.
// Candidate validation checks such a header again at the candidate's
// intersection, where the selected chain's later registration of the
// producer does not exist; a header without a verdict is left to block
// application.
func TestForkCandidateRechecksHeaderVerdictAtIntersection(t *testing.T) {
	t.Parallel()

	f := newStaleForkFixture(t)
	block := f.candidate.blocks[0].Block
	pool := block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	require.Less(t, f.ancestorTip.Point.Slot, block.SlotNumber())
	seedPoolRegistrationAtSlot(
		t, f.ls.db, pool[:], lcommon.Blake2b256Hash(vrfKey).Bytes(),
		f.ancestorTip.Point.Slot+1,
	)
	validate := func(verdict uint64) error {
		path := []ChainsyncEvent{f.candidate.path[0]}
		path[0].HeaderCryptoVerificationGeneration = verdict
		return f.ls.validateForkCandidate(
			context.Background(), f.candidate.ancestor, f.candidate.localTip,
			[]gledger.Block{block}, path,
		)
	}

	require.NoError(t, validate(0))
	err = validate(f.ls.CurrentHeaderCryptoVerificationGeneration())
	require.ErrorIs(t, err, models.ErrPoolNotFound)
	require.ErrorContains(t, err, "against its intersection")
}

// A fork header from an epoch the ledger has not reached, whose parameters
// cannot be forecast, defers rather than passing unchecked: the current
// limits would reject it, and the limits that govern its epoch are unknown.
func TestForkHeaderSizeLimitsDeferWhenEpochParametersUnresolved(t *testing.T) {
	t.Parallel()

	const headerSize = 600
	tb := forkTestBlock(t, 0x81)
	tb.block.header.SetCbor(make([]byte, headerSize))
	ls := sizeLimitLedger(t, tb, 1023, 1_000)
	slot := tb.block.SlotNumber()
	ls.epochCache[0].LengthInSlots = uint(slot) - 10
	ls.epochCache = append(ls.epochCache,
		models.Epoch{
			EpochId:       6,
			StartSlot:     slot - 10,
			SlotLength:    1_000,
			LengthInSlots: 5,
			EraId:         eras.ShelleyEraDesc.Id,
			Nonce:         tb.epochNonce,
		},
		models.Epoch{
			EpochId:       7,
			StartSlot:     slot - 5,
			SlotLength:    1_000,
			LengthInSlots: 1_000,
			EraId:         eras.ShelleyEraDesc.Id,
			Nonce:         tb.epochNonce,
		},
	)
	ls.currentEpoch = ls.epochCache[0]
	setTestLedgerTip(ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(slot-20, bytes.Repeat([]byte{0x63}, 32)),
		BlockNumber: 10,
	})
	// Without a hard-fork shape the epoch-7 forecast cannot be made.
	ls.config.CardanoNodeConfig = nil
	ls.publishSnapshotsLocked()
	require.Nil(t, ls.genesisOverlayProtocolParamsForBlockInEpoch(
		t.Context(),
		tb.block, ls.epochCache[2],
	), "the fixture must leave the epoch's parameters unresolved")

	err := ls.verifySelectedBlockHeaderStateWithCache(
		t.Context(), tb.block, 7, ls.epochCacheSnapshot(), tb.epochNonce,
		forkIntersectionBefore(t, slot),
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.ErrorContains(t, err, "block size limits")
}
