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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// After a local rollback across an epoch boundary the published epoch cache
// ends at the anchor's epoch. A peer's winning fork whose headers reach into
// the next epoch must still be verifiable: its epoch and nonce follow from the
// fork's own ancestry, as in TestValidatePeerChainSelectionHeaderCryptoUsesForkNonce.
// Deferring it ("no cached epoch data") leaves the node unable to ever select
// the fork, because only applying the fork would extend the cache. The local
// chain's own forecast of that epoch must not stand in for the fork's.
func TestValidatePeerChainSelectionHeaderCryptoAfterRollbackAcrossEpochBoundary(
	t *testing.T,
) {
	t.Parallel()

	for _, forecast := range []bool{false, true} {
		t.Run(fmt.Sprintf("local forecast %t", forecast), func(t *testing.T) {
			t.Parallel()
			testPeerForkAcrossRolledBackBoundary(t, forecast)
		})
	}
}

func testPeerForkAcrossRolledBackBoundary(t *testing.T, localForecast bool) {
	t.Helper()

	cfg := newHighFreqShelleyGenesisCfg(t)
	cfg.ShelleyGenesisHash = hex.EncodeToString(bytes.Repeat([]byte{0x07}, 32))
	sourceNonce := bytes.Repeat([]byte{0x21}, lcommon.Blake2b256Size)
	anchor := createTestBlockWithNonceAtSlots(
		t, [32]byte{80}, sourceNonce, 10, 100,
		make([]byte, lcommon.Blake2b256Size), tamperNone,
	)
	anchorPoint := ocommon.NewPoint(
		anchor.block.SlotNumber(), anchor.block.Hash().Bytes(),
	)
	anchorNonce, err := eras.BabbageEraDesc.CalculateEtaVFunc(
		cfg, sourceNonce, anchor.block,
	)
	require.NoError(t, err)
	forkBlockNumber := anchor.block.BlockNumber() + 1
	forkHeader := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t, [32]byte{81}, sourceNonce, 300, 400, anchorPoint.Hash,
		&forkBlockNumber, tamperNone,
	)
	// The epoch is short enough that the fork lies past the candidate-nonce
	// cutoff, so the next epoch's nonce uses the epoch's own candidate.
	forkCandidate := sourceNonce

	const targetEpochStart = uint64(1_000)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(
		t,
		cm.PrimaryChain().AddLocalBlock(context.Background(), anchor.block),
	)
	require.NoError(t, seedBlockNonce(t, db,
		anchorPoint.Hash, anchorPoint.Slot, anchorNonce, false, nil,
	))

	epoch5 := models.Epoch{
		EpochId:        5,
		StartSlot:      0,
		SlotLength:     1_000,
		LengthInSlots:  uint(targetEpochStart),
		EraId:          eras.BabbageEraDesc.Id,
		Nonce:          sourceNonce,
		EvolvingNonce:  sourceNonce,
		CandidateNonce: sourceNonce,
	}
	// The cache and current epoch end at epoch 5: epoch 6 was rolled back.
	ls := &LedgerState{
		db:           db,
		chain:        cm.PrimaryChain(),
		epochCache:   []models.Epoch{epoch5},
		currentEra:   eras.BabbageEraDesc,
		currentEpoch: epoch5,
		currentTip: ochainsync.Tip{
			Point:       anchorPoint,
			BlockNumber: anchor.block.BlockNumber(),
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, forkHeader.block.Hash().Bytes()) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				forkHeader.block.SlotNumber(),
				forkHeader.block.Hash().Bytes(),
			),
			BlockHeader: forkHeader.block.Header(),
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, anchorPoint.Hash, true
	}
	ls.slotsPerKESPeriod.Store(anchor.slotsPerKesPeriod)
	ls.publishSnapshotsLocked()

	extraEntropy, err := ls.recordedExtraEntropyForEpoch(6, eras.BabbageEraDesc.Id)
	require.NoError(t, err)
	forkEpochNonce, err := epochengine.AssembleEpochNonce(
		forkCandidate, ls.epochCache[0].LastEpochBlockNonce, extraEntropy,
	)
	require.NoError(t, err)
	targetBlockNumber := forkHeader.block.BlockNumber() + 1
	target := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t, [32]byte{82}, forkEpochNonce, targetEpochStart,
		targetEpochStart+100, forkHeader.block.Hash().Bytes(),
		&targetBlockNumber, tamperNone,
	)
	seedBlockPoolRegistration(t, db, forkHeader.block)
	seedPoolStakeSnapshot(
		t, db, 4, ptrHash(forkHeader.block.IssuerVkey().Hash()), 1_000_000_000,
	)
	seedBlockPoolRegistration(t, db, target.block)
	seedPoolStakeSnapshot(
		t, db, 5, ptrHash(target.block.IssuerVkey().Hash()), 1_000_000_000,
	)

	if localForecast {
		_, err = ls.ensureEpochForSlot(t.Context(), targetEpochStart)
		require.NoError(t, err)
		require.NotNil(t, ls.headerForecast.Load())
	}

	err = ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		target.block.Header(),
	)
	require.NoError(t, err)
}

func ptrHash(h lcommon.Blake2b224) []byte { return h[:] }

func newForecastTestLedger(
	t *testing.T,
	cacheEra, currentEra eras.EraDesc,
	transition hardfork.TransitionInfo,
	tipSlot uint64,
) *LedgerState {
	t.Helper()
	cfg := newHighFreqShelleyGenesisCfg(t)
	epoch5 := models.Epoch{
		EpochId:       5,
		StartSlot:     0,
		SlotLength:    1_000,
		LengthInSlots: 1_000,
		EraId:         cacheEra.Id,
		Nonce:         bytes.Repeat([]byte{0x21}, lcommon.Blake2b256Size),
	}
	ls := &LedgerState{
		epochCache:     []models.Epoch{epoch5},
		currentEra:     currentEra,
		currentEpoch:   epoch5,
		transitionInfo: transition,
		currentTip: ochainsync.Tip{
			Point: ocommon.NewPoint(tipSlot, bytes.Repeat([]byte{1}, 32)),
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	ls.publishSnapshotsLocked()
	return ls
}

// A deferred cause that is not an uncovered-epoch condition, such as a summary
// that could not be built, says nothing about the forecast horizon. The
// forecast must verify the horizon itself rather than guess same-era epochs
// past it.
func TestForecastPeerForkEpochCacheRejectsSlotBeyondHorizon(t *testing.T) {
	t.Parallel()
	ls := newForecastTestLedger(
		t, eras.BabbageEraDesc, eras.BabbageEraDesc,
		hardfork.NewTransitionUnknown(), 100,
	)
	snapshot := ls.loadConsensusSnapshot()
	cause := errors.New("build forecast failed")
	cause = fmt.Errorf("%w: %w", errHeaderVerificationDeferred, cause)

	_, ok := ls.forecastPeerForkEpochCache(snapshot, 1_500, cause)
	require.True(t, ok, "slot inside the horizon is forecast")
	_, ok = ls.forecastPeerForkEpochCache(snapshot, 4_500, cause)
	require.False(t, ok, "slot beyond the horizon must not be forecast")
}

// The forecast must not cross a confirmed hard-fork boundary because the
// published era and the cache tail's era disagree.
func TestForecastPeerForkEpochCacheRejectsIncoherentEra(t *testing.T) {
	t.Parallel()
	ls := newForecastTestLedger(
		t, eras.BabbageEraDesc, eras.ConwayEraDesc,
		hardfork.NewTransitionKnown(6), 100,
	)
	snapshot := ls.loadConsensusSnapshot()
	cause := fmt.Errorf("%w: no cached epoch", errHeaderVerificationDeferred)

	_, ok := ls.forecastPeerForkEpochCache(snapshot, 1_500, cause)
	require.False(t, ok)
}

// Verifying a header two epochs past the cache needs the epoch between: the
// electing snapshot of epoch 7 is epoch 6's, and a cache holding only the
// target would report it unplaceable.
func TestForecastEpochCacheThroughIncludesIntermediateEpochs(t *testing.T) {
	t.Parallel()
	ls := newForecastTestLedger(
		t, eras.BabbageEraDesc, eras.BabbageEraDesc,
		hardfork.NewTransitionUnknown(), 900,
	)
	snapshot := ls.loadConsensusSnapshot()

	cache, ok := ls.forecastEpochCacheThrough(snapshot, 2_500)
	require.True(t, ok)
	require.Len(t, cache, 3)
	require.Equal(t, uint64(6), cache[1].EpochId)
	require.Equal(t, uint64(7), cache[2].EpochId)
}
