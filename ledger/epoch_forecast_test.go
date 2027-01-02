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
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// Verifying a block of the next epoch before the boundary block is applied
// must not show that epoch to snapshot readers.
func TestHeaderVerificationDoesNotPublishNextEpoch(t *testing.T) {
	t.Parallel()

	f := newBlockfetchRollbackFixture(t)
	block := prepareForecastLedger(f)
	ls := f.ls
	before := ls.loadConsensusSnapshot()

	// The header carries no proofs, so validation fails after the forecast.
	require.Error(t, ls.ValidateForgedBlock(t.Context(), block, nil))
	require.NotNil(t, ls.headerForecast.Load(), "no forecast was made")

	after := ls.loadConsensusSnapshot()
	require.Len(t, after.epochCache, 1, "next epoch published")
	require.Equal(t, before.generation, after.generation,
		"verification published a snapshot")
	_, err := ls.epochForSlot(1005)
	require.Error(t, err, "snapshot readers see the next epoch")
	epochs, err := ls.GetEpochs()
	require.NoError(t, err)
	for _, epoch := range epochs {
		require.Equal(t, before.epochCache[0].EpochId, epoch.EpochId)
	}
}

// Verification forecasts the next epoch without taking the ledger lock or
// waiting for a header pin, with or without fork candidate validation.
func TestHeaderEpochForecastTakesNoPublisherLock(t *testing.T) {
	t.Parallel()

	for _, fork := range []bool{false, true} {
		t.Run(fmt.Sprintf("fork validation %t", fork), func(t *testing.T) {
			t.Parallel()

			ls, _ := newAdvanceFixture(t, func(*LedgerState) {})
			release, ok := ls.PinHeaderCryptoVerificationGeneration(
				ls.CurrentHeaderCryptoVerificationGeneration(),
			)
			require.True(t, ok)
			ls.Lock()

			ctx := context.WithValue(
				t.Context(), forkCandidateValidationContextKey{}, fork,
			)
			var (
				epoch models.Epoch
				err   error
			)
			done := make(chan struct{})
			go func() {
				defer close(done)
				epoch, err = ls.ensureEpochForSlot(ctx, 1005)
			}()

			returned := closedWithin(lockWait, done)
			ls.Unlock()
			release()
			<-done

			require.True(t, returned,
				"verification waited for the ledger lock or a header pin")
			require.NoError(t, err)
			require.NotEmpty(t, epoch.Nonce)
			require.Zero(t, ls.txValidationTransitions.Load())
		})
	}
}

// newNextEpochForecastFixture returns a ledger in the epoch before
// forecastRollbackEpochLength with two blocks on its chain.
func newNextEpochForecastFixture(
	t *testing.T,
) *chainsyncRollbackFixture {
	t.Helper()

	parentHash := testHashBytes("ancestor-parent")
	ancestorHash := testHashBytes("ancestor-block")
	fixture := newChainsyncRollbackFixtureWithBlocks(
		t, newTestDB(t),
		chain.RawBlock{
			Slot: 10, Hash: ancestorHash, BlockNumber: 1,
			Type: 1, PrevHash: parentHash, Cbor: chainsyncFixtureBlockCbor,
		},
		chain.RawBlock{
			Slot: 20, Hash: testHashBytes("current-block"), BlockNumber: 2,
			Type: 1, PrevHash: ancestorHash, Cbor: chainsyncFixtureBlockCbor,
		}, nil,
	)
	ls := fixture.ls
	ls.config.CardanoNodeConfig.ShelleyGenesisHash = strings.Repeat("01", 32)
	require.NoError(t, seedDB(t, ls.db).SetEpoch(
		0, forecastRollbackEpoch, testHashBytes("source-epoch"),
		nil, nil, nil, eras.ConwayEraDesc.Id, 1_000,
		forecastRollbackEpochLength, nil,
	))
	epoch, err := seedDB(t, ls.db).GetEpoch(forecastRollbackEpoch, nil)
	require.NoError(t, err)
	ls.currentEpoch = *epoch
	ls.currentEra = eras.ConwayEraDesc
	ls.epochCache = []models.Epoch{*epoch}
	ls.publishSnapshotsLocked()
	return fixture
}

const (
	forecastRollbackEpoch       = 3
	forecastRollbackEpochLength = 432_000
)

// A rollback discards the forecast made on the abandoned branch, and the
// verdicts made with it. Without a forecast the same rollback leaves the
// header verification context, and so the verdicts, in place.
func TestHeaderEpochForecastRecomputedAfterRollback(t *testing.T) {
	t.Parallel()

	// The fixture publishes no protocol parameters, which a rollback loads.
	// Take them from a rolled-back twin so the rollback under test changes no
	// published header verification input.
	twin := newNextEpochForecastFixture(t)
	require.NoError(t, twin.ls.rollbackChainAndStateDeferred(
		t.Context(), twin.ancestorTip.Point, nil,
	))
	settled := twin.ls.loadConsensusSnapshot()

	for _, forecast := range []bool{false, true} {
		t.Run(fmt.Sprintf("forecast %t", forecast), func(t *testing.T) {
			t.Parallel()

			fixture := newNextEpochForecastFixture(t)
			ls := fixture.ls
			ls.Lock()
			ls.currentPParams = settled.currentPParams
			ls.syntheticV2CostModel = settled.syntheticV2CostModelInEffect
			ls.publishSnapshotsLocked()
			ls.Unlock()

			if forecast {
				stale, err := ls.ensureEpochForSlot(
					t.Context(), forecastRollbackEpochLength,
				)
				require.NoError(t, err)
				require.Equal(t, fixture.currentNonce, stale.Nonce)
			}
			_, before := ls.currentHeaderVerificationContext()

			require.NoError(t, ls.rollbackChainAndStateDeferred(
				t.Context(), fixture.ancestorTip.Point, nil,
			))

			_, after := ls.currentHeaderVerificationContext()
			if !forecast {
				require.Equal(t, before, after)
				return
			}
			require.NotEqual(t, before, after,
				"verdicts made with the abandoned nonce stay current")
			fresh, err := ls.ensureEpochForSlot(
				t.Context(), forecastRollbackEpochLength,
			)
			require.NoError(t, err)
			require.Equal(t, fixture.ancestorNonce, fresh.Nonce,
				"verification kept the abandoned branch's nonce")
		})
	}
}

// A raw chain rewind that the ledger has not followed yet discards the
// forecast made on the removed blocks.
func TestHeaderEpochForecastRecomputedAfterChainRewind(t *testing.T) {
	t.Parallel()

	fixture := newNextEpochForecastFixture(t)
	ls := fixture.ls

	stale, err := ls.ensureEpochForSlot(t.Context(), forecastRollbackEpochLength)
	require.NoError(t, err)

	require.NoError(t, ls.chain.Rollback(
		t.Context(), fixture.ancestorTip.Point,
	))

	fresh, err := ls.ensureEpochForSlot(t.Context(), forecastRollbackEpochLength)
	require.NoError(t, err)
	require.NotEqual(t, stale.LastEpochBlockNonce, fresh.LastEpochBlockNonce,
		"forecast kept the removed block's nonce inputs")
}

// forecastedNextEpochFixture returns a fixture whose ledger holds a header
// forecast for the epoch after the published one, and the first slot of it.
func forecastedNextEpochFixture(
	t *testing.T,
) (*chainsyncRollbackFixture, uint64) {
	t.Helper()

	fixture := newNextEpochForecastFixture(t)
	slot := uint64(forecastRollbackEpochLength)
	_, err := fixture.ls.epochForSlot(slot)
	require.Error(t, err, "the published cache already reaches the slot")
	require.NoError(t, fixture.ls.forecastHeaderEpoch(t.Context(), slot))
	require.NotNil(t, fixture.ls.headerForecast.Load(), "no forecast was made")
	return fixture, slot
}

// The readers below take the next epoch from the header forecast, which no
// snapshot reader sees, so each is checked against a forecast alone.

func TestHasCachedEpochNonceForSlotSeesForecast(t *testing.T) {
	t.Parallel()

	fixture := newNextEpochForecastFixture(t)
	slot := uint64(forecastRollbackEpochLength)
	require.False(t, fixture.ls.hasCachedEpochNonceForSlot(slot))
	require.NoError(t, fixture.ls.forecastHeaderEpoch(t.Context(), slot))
	require.True(t, fixture.ls.hasCachedEpochNonceForSlot(slot))
}

func TestBlockPipelineEta0ProviderSeesForecast(t *testing.T) {
	t.Parallel()

	fixture := newNextEpochForecastFixture(t)
	slot := uint64(forecastRollbackEpochLength)
	_, err := fixture.ls.blockPipelineEta0Provider(slot)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)

	fixture, slot = forecastedNextEpochFixture(t)
	eta0, err := fixture.ls.blockPipelineEta0Provider(slot)
	require.NoError(t, err)
	require.NotEmpty(t, eta0)
}

func TestGenesisOverlayParamsSeeForecast(t *testing.T) {
	t.Parallel()

	fixture := newNextEpochForecastFixture(t)
	ls := fixture.ls
	const nextEpoch = forecastRollbackEpoch + 1
	persisted := conwayBlockTestPparams()
	persisted.MaxBlockBodySize = 77_777
	fillRats(reflect.ValueOf(persisted).Elem())
	encoded, err := cbor.Encode(persisted)
	require.NoError(t, err)
	require.NoError(t, seedDB(t, ls.db).SetPParams(
		encoded, forecastRollbackEpochLength, nextEpoch,
		eras.ConwayEraDesc.Id, nil,
	))
	slot := uint64(forecastRollbackEpochLength)
	block := &forecastTestBlock{slot: slot}

	// Unforecast, the slot falls back to the published parameters.
	got, ok := ls.genesisOverlayProtocolParamsForBlock(t.Context(), block).(*conway.ConwayProtocolParameters)
	require.False(t, ok && got.MaxBlockBodySize == persisted.MaxBlockBodySize)

	require.NoError(t, ls.forecastHeaderEpoch(t.Context(), slot))
	got, ok = ls.genesisOverlayProtocolParamsForBlock(t.Context(), block).(*conway.ConwayProtocolParameters)
	require.True(t, ok, "forecast epoch's parameters were not resolved")
	require.Equal(t, persisted.MaxBlockBodySize, got.MaxBlockBodySize)
}

func TestElectingPoolStakeSeesForecast(t *testing.T) {
	t.Parallel()

	fixture := newNextEpochForecastFixture(t)
	ls := fixture.ls
	pool := electingTestPool(1)
	// The forecast epoch is elected by the mark snapshot of the ledger epoch.
	seedPoolStakeSnapshotOfType(
		t, ls.db, forecastRollbackEpoch,
		models.PoolStakeSnapshotTypeMark, pool[:], 700, 0,
	)
	slot := uint64(forecastRollbackEpochLength)
	_, err := ls.ElectingPoolStake(slot, pool)
	require.ErrorIs(t, err, ErrLeaderStakeSnapshotUnavailable)

	require.NoError(t, ls.forecastHeaderEpoch(t.Context(), slot))
	stake, err := ls.ElectingPoolStake(slot, pool)
	require.NoError(t, err)
	require.Equal(t, uint64(700), stake)
}

// fillRats sets every unset rational in v, which cannot be encoded as nil.
func fillRats(v reflect.Value) {
	ratType := reflect.TypeFor[cbor.Rat]()
	switch {
	case v.Type() == ratType:
		if v.Field(0).IsNil() {
			v.Field(0).Set(reflect.ValueOf(big.NewRat(1, 2)))
		}
	case v.Kind() == reflect.Pointer && v.Type().Elem() == ratType:
		if v.IsNil() {
			v.Set(reflect.New(ratType))
		}
		fillRats(v.Elem())
	case v.Kind() == reflect.Struct:
		for _, field := range v.Fields() {
			if field.CanSet() {
				fillRats(field)
			}
		}
	}
}

// forecastTestBlock is a Conway block known only by slot and era.
type forecastTestBlock struct {
	gledger.Block
	slot uint64
}

func (b *forecastTestBlock) Era() lcommon.Era { return conway.EraConway }

func (b *forecastTestBlock) SlotNumber() uint64 { return b.slot }

// forecastHideHandler rewinds the raw chain once the forecast is stored, the
// moment a rewind hides it from the re-read.
type forecastHideHandler struct {
	slog.Handler
	onStored func()
	fired    atomic.Bool
}

func (h *forecastHideHandler) Handle(
	ctx context.Context,
	r slog.Record,
) error {
	if r.Message == "forecast next epoch for header verification" &&
		h.fired.CompareAndSwap(false, true) {
		h.onStored()
	}
	return h.Handler.Handle(ctx, r)
}

// A raw chain rewind between storing the forecast and reading it back hides
// the forecast. The header is not at fault: admission must retry it, not
// reject it.
func TestEnsureEpochForSlotRetriesWhenForecastIsHidden(t *testing.T) {
	t.Parallel()

	fixture := newNextEpochForecastFixture(t)
	ls := fixture.ls
	ls.config.Logger = slog.New(&forecastHideHandler{
		Handler: slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		}),
		onStored: func() {
			require.NoError(t, ls.chain.Rollback(
				t.Context(), fixture.ancestorTip.Point,
			))
		},
	})

	_, err := ls.ensureEpochForSlot(t.Context(), forecastRollbackEpochLength)
	require.ErrorIs(t, err, errHeaderVerificationContextChanged)
	require.True(t, IsHeaderVerificationContextTransient(err))
}

// A transient verification context is not a verdict on the deferred header, so
// it is not typed as a validation failure the pipeline rewinds past.
func TestDeferredHeaderVerificationFailureClassification(t *testing.T) {
	t.Parallel()

	point := ocommon.NewPoint(10, testHashBytes("deferred"))
	var source ouroboros.ConnectionId

	transient := fmt.Errorf("verify: %w", errHeaderVerificationContextChanged)
	err := deferredHeaderVerificationFailure(point, source, transient)
	var validationErr *headerValidationError
	require.False(t, errors.As(err, &validationErr))
	require.True(t, IsHeaderVerificationContextTransient(err))

	err = deferredHeaderVerificationFailure(point, source, errors.New("bad vrf"))
	require.ErrorAs(t, err, &validationErr)
	require.Equal(t, point, validationErr.BlockPoint)
}
