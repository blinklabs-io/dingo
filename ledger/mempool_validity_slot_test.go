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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const (
	validitySlotTestTip       = 100
	validitySlotTestWallClock = 10_000
)

// newValiditySlotTestLedger returns a ledger that applies only the
// validity-interval rule, with its applied tip at validitySlotTestTip and its
// wall clock near validitySlotTestWallClock, far ahead of the tip.
func newValiditySlotTestLedger(t *testing.T) *LedgerState {
	t.Helper()
	ls := newFakeEraLedgerState(
		newStorageFaultTestDB(t),
		allegra.UtxoValidateOutsideValidityIntervalUtxo,
		nil,
	)
	ls.slotClock = NewSlotClock(
		newMockSlotTimeProvider(
			time.Now().Add(-validitySlotTestWallClock*time.Second),
			time.Second,
			100_000,
		),
		DefaultSlotClockConfig(),
	)
	wall, err := ls.CurrentSlot()
	require.NoError(t, err)
	require.Greater(t, wall, uint64(validitySlotTestTip+10))
	setValiditySlotTestTip(ls, validitySlotTestTip)
	return ls
}

func setValiditySlotTestTip(ls *LedgerState, slot uint64) {
	ls.Lock()
	defer ls.Unlock()
	ls.currentTip = ochainsync.Tip{
		Point:       ocommon.NewPoint(slot, make([]byte, 32)),
		BlockNumber: slot,
	}
	ls.publishSnapshotsLocked()
}

var validitySlotTestInput = shelley.ShelleyTransactionInput{
	TxId:        lcommon.Blake2b256{0x01},
	OutputIndex: 0,
}

func validitySlotTestTx(start, hereafter uint64) *conway.ConwayTransaction {
	return &conway.ConwayTransaction{
		TxIsValid: true,
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{validitySlotTestInput},
			),
			TxValidityIntervalStart: start,
			Ttl:                     hereafter,
		},
	}
}

// validitySlotTestPaths runs a transaction through every mempool entry point
// of the ledger: plain validation, the mempool session, and the admission and
// revalidation sessions.
func validitySlotTestPaths(
	ls *LedgerState,
) map[string]func(lcommon.Transaction) error {
	created := map[utxoref.Key]lcommon.Utxo{
		utxoref.ForInput(validitySlotTestInput): {
			Id:     validitySlotTestInput,
			Output: &shelley.ShelleyTransactionOutput{},
		},
	}
	type validateFunc = func(
		lcommon.Transaction,
		map[utxoref.Key]struct{},
		map[utxoref.Key]lcommon.Utxo,
		*utxoref.StateOverlay,
	) error
	resolving := func(
		open func(context.Context, func(
			validateFunc,
			func() bool,
			func(func() error) (bool, error),
			func([]byte) (bool, error),
		) error) error,
	) func(lcommon.Transaction) error {
		return func(tx lcommon.Transaction) error {
			return open(context.Background(), func(
				validate validateFunc,
				_ func() bool,
				_ func(func() error) (bool, error),
				_ func([]byte) (bool, error),
			) error {
				return validate(tx, nil, created, nil)
			})
		}
	}
	return map[string]func(lcommon.Transaction) error{
		"ValidateTx": ls.ValidateTx,
		"WithMempoolTxValidationSession": func(tx lcommon.Transaction) error {
			return ls.WithMempoolTxValidationSession(context.Background(), func(
				validate validateFunc,
				_ func() bool,
				_ func(func() error) (bool, error),
			) error {
				return validate(tx, nil, created, nil)
			})
		},
		"WithResolvingTxValidationSession": resolving(func(
			ctx context.Context,
			fn func(
				validateFunc,
				func() bool,
				func(func() error) (bool, error),
				func([]byte) (bool, error),
			) error,
		) error {
			return ls.WithResolvingTxValidationSession(ctx, func(
				validate validateFunc,
				stillCurrent func() bool,
				commit func(func() error) (bool, error),
				_ func([]models.UtxoId) ([]models.Utxo, error),
				isApplied func([]byte) (bool, error),
			) error {
				return fn(validate, stillCurrent, commit, isApplied)
			})
		}),
		"WithResolvingTxRevalidationSession": resolving(func(
			ctx context.Context,
			fn func(
				validateFunc,
				func() bool,
				func(func() error) (bool, error),
				func([]byte) (bool, error),
			) error,
		) error {
			return ls.WithResolvingTxRevalidationSession(ctx, func(
				validate validateFunc,
				stillCurrent func() bool,
				commit func(func() error) (bool, error),
				_ func([]models.UtxoId) ([]models.Utxo, error),
				isApplied func([]byte) (bool, error),
			) error {
				return fn(validate, stillCurrent, commit, isApplied)
			})
		}),
	}
}

// TestMempoolValidationRejectsLowerBoundPastSlotAfterTip requires a
// transaction whose invalid-before lies past the slot after the applied tip to
// be rejected, even though the wall clock has already reached it: the
// reference mempool judges the interval at that slot, not the clock.
func TestMempoolValidationRejectsLowerBoundPastSlotAfterTip(t *testing.T) {
	t.Parallel()
	ls := newValiditySlotTestLedger(t)
	for name, validate := range validitySlotTestPaths(ls) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := validate(validitySlotTestTx(validitySlotTestTip+2, 0))
			_, outside := errors.AsType[allegra.OutsideValidityIntervalUtxoError](
				err,
			)
			require.Truef(t, outside, "invalid-before tip+2: got %v", err)
			require.NoError(
				t,
				validate(validitySlotTestTx(validitySlotTestTip+1, 0)),
				"invalid-before tip+1 is valid at the slot after the tip",
			)
		})
	}
}

// TestMempoolValidationAcceptsUpperBoundPastSlotAfterTip requires a
// transaction whose invalid-hereafter lies past the slot after the applied tip
// to be accepted, even though the wall clock has already passed it: the next
// block can still include it.
func TestMempoolValidationAcceptsUpperBoundPastSlotAfterTip(t *testing.T) {
	t.Parallel()
	ls := newValiditySlotTestLedger(t)
	for name, validate := range validitySlotTestPaths(ls) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.NoError(
				t,
				validate(validitySlotTestTx(0, validitySlotTestTip+2)),
				"invalid-hereafter tip+2 is valid at the slot after the tip",
			)
			err := validate(validitySlotTestTx(0, validitySlotTestTip+1))
			_, outside := errors.AsType[allegra.OutsideValidityIntervalUpperBoundUtxoError](
				err,
			)
			require.Truef(t, outside, "invalid-hereafter tip+1: got %v", err)
		})
	}
}

// TestMempoolRevalidationExpiresUpperBoundWithTip requires revalidation to
// expire a transaction when the applied tip, not the wall clock, reaches the
// slot before its invalid-hereafter.
func TestMempoolRevalidationExpiresUpperBoundWithTip(t *testing.T) {
	t.Parallel()
	ls := newValiditySlotTestLedger(t)
	revalidate := validitySlotTestPaths(ls)["WithResolvingTxRevalidationSession"]
	tx := validitySlotTestTx(0, validitySlotTestTip+2)
	require.NoError(
		t,
		revalidate(tx),
		"valid while the tip is at %d",
		validitySlotTestTip,
	)
	setValiditySlotTestTip(ls, validitySlotTestTip+1)
	err := revalidate(tx)
	_, outside := errors.AsType[allegra.OutsideValidityIntervalUpperBoundUtxoError](
		err,
	)
	require.Truef(t, outside, "expired once the tip reaches tip+1: got %v", err)
}

// TestForgeValidationKeepsCurrentSlot requires the block builder's unpinned
// fallbacks, ValidateTxWithOverlay and WithTxValidationSession, to keep
// judging at the current slot, the slot its block carries.
func TestForgeValidationKeepsCurrentSlot(t *testing.T) {
	t.Parallel()
	ls := newValiditySlotTestLedger(t)
	created := map[utxoref.Key]lcommon.Utxo{
		utxoref.ForInput(validitySlotTestInput): {
			Id:     validitySlotTestInput,
			Output: &shelley.ShelleyTransactionOutput{},
		},
	}
	tx := validitySlotTestTx(0, validitySlotTestTip+2)
	for name, validate := range map[string]func() error{
		"ValidateTxWithOverlay": func() error {
			return ls.ValidateTxWithOverlay(tx, nil, created, nil)
		},
		"WithTxValidationSession": func() error {
			return ls.WithTxValidationSession(context.Background(), func(
				validate func(
					lcommon.Transaction,
					map[utxoref.Key]struct{},
					map[utxoref.Key]lcommon.Utxo,
					*utxoref.StateOverlay,
				) error,
				_ func() bool,
				_ func(func() error) (bool, error),
			) error {
				return validate(tx, nil, created, nil)
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := validate()
			_, outside := errors.AsType[allegra.OutsideValidityIntervalUpperBoundUtxoError](
				err,
			)
			require.Truef(t, outside, "expired at the current slot: got %v", err)
		})
	}
}

func TestTxValidationSnapshotNextLedgerSlot(t *testing.T) {
	t.Parallel()
	origin := txValidationSnapshot{tipPoint: ocommon.NewPointOrigin()}
	require.Equal(t, uint64(0), origin.nextLedgerSlot())
	atZero := txValidationSnapshot{
		tipPoint: ocommon.NewPoint(0, make([]byte, 32)),
	}
	require.Equal(t, uint64(1), atZero.nextLedgerSlot())
	at := txValidationSnapshot{
		tipPoint: ocommon.NewPoint(41, make([]byte, 32)),
	}
	require.Equal(t, uint64(42), at.nextLedgerSlot())
}

// TestMempoolValidationTicksEpochBoundaryAfterTip requires every mempool entry
// point to judge a transaction in the epoch of the slot after the applied tip:
// with the tip on an epoch's last slot, that slot opens the next epoch, whose
// boundary effects the reference mempool applies when it ticks its ledger
// state there.
func TestMempoolValidationTicksEpochBoundaryAfterTip(t *testing.T) {
	t.Parallel()

	const (
		oldTreasury = uint64(1_000)
		donation    = uint64(100)
	)
	for _, tc := range []struct {
		name         string
		tipOffset    uint64
		wantTreasury uint64
	}{
		{name: "tip before last slot", tipOffset: 98, wantTreasury: oldTreasury},
		{
			name:         "tip on last slot",
			tipOffset:    99,
			wantTreasury: oldTreasury + donation,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture := newTreasuryRolloverFixture(t, oldTreasury)
			seedEmptyRewardBasisForRollover(
				t,
				fixture.db,
				fixture.currentEpoch,
				fixture.currentPParams,
			)
			require.NoError(t, seedDB(t, fixture.db).AddNetworkDonation(
				fixture.currentEpoch.StartSlot+50,
				fixture.currentEpoch.EpochId,
				donation,
				nil,
			))
			validationEra := eras.ConwayEraDesc
			validationEra.ValidateTxFunc = func(
				_ lcommon.Transaction,
				_ uint64,
				state lcommon.LedgerState,
				_ lcommon.ProtocolParameters,
			) error {
				provider, ok := state.(interface {
					TreasuryValue() (uint64, error)
				})
				if !ok {
					return errors.New("validation state does not expose treasury")
				}
				got, err := provider.TreasuryValue()
				if err != nil {
					return err
				}
				if got != tc.wantTreasury {
					return fmt.Errorf(
						"treasury = %d, want %d",
						got,
						tc.wantTreasury,
					)
				}
				return nil
			}
			fixture.ls.currentEra = validationEra
			fixture.ls.activeEras = []eras.EraDesc{validationEra}
			fixture.ls.epochCache = []models.Epoch{fixture.currentEpoch}
			attachTestLiveSet(t, fixture.ls)
			fixture.ls.metrics.init(prometheus.NewRegistry())
			setValiditySlotTestTip(
				fixture.ls,
				fixture.currentEpoch.StartSlot+tc.tipOffset,
			)

			for name, validate := range validitySlotTestPaths(fixture.ls) {
				t.Run(name, func(t *testing.T) {
					require.NoError(t, validate(validitySlotTestTx(0, 0)))
					requireTreasuryValue(t, fixture.ls, nil, oldTreasury)
				})
			}
		})
	}
}

// TestValidateTxCoreJudgesAtGivenSnapshot requires validateTxCore to validate
// at the snapshot its caller decided the reference slot and epoch tick from,
// not at a later one: a block applied in between must not move the slot.
func TestValidateTxCoreJudgesAtGivenSnapshot(t *testing.T) {
	t.Parallel()
	ls := newValiditySlotTestLedger(t)
	snapshot := ls.txValidationSnapshot()
	snapshot.referenceSlot = snapshot.nextLedgerSlot()
	setValiditySlotTestTip(ls, validitySlotTestTip+100)

	created := map[utxoref.Key]lcommon.Utxo{
		utxoref.ForInput(validitySlotTestInput): {
			Id:     validitySlotTestInput,
			Output: &shelley.ShelleyTransactionOutput{},
		},
	}
	validate := func(tx lcommon.Transaction) error {
		return ls.validateTxCore(tx, snapshot, func(txn ledgerdb.Txn) *LedgerView {
			return &LedgerView{txn: txn, ls: ls, intraBlockUtxos: created}
		})
	}
	require.NoError(
		t,
		validate(validitySlotTestTx(0, validitySlotTestTip+2)),
		"invalid-hereafter tip+2 is valid at the snapshot's tip+1",
	)
	err := validate(validitySlotTestTx(validitySlotTestTip+50, 0))
	_, outside := errors.AsType[allegra.OutsideValidityIntervalUtxoError](err)
	require.Truef(t, outside, "invalid-before tip+50 at the snapshot's tip+1: got %v", err)
}
