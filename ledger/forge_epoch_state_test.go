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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestTxValidationSessionTicksEpochBoundary(t *testing.T) {
	t.Parallel()

	const (
		oldTreasury = uint64(1_000)
		donation    = uint64(100)
	)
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

	wantTreasury := oldTreasury
	validatorCalls := 0
	validationEra := eras.ConwayEraDesc
	validationEra.ValidateTxFunc = func(
		_ lcommon.Transaction,
		_ uint64,
		state lcommon.LedgerState,
		_ lcommon.ProtocolParameters,
	) error {
		validatorCalls++
		provider, ok := state.(interface {
			TreasuryValue() (uint64, error)
		})
		if !ok {
			return fmt.Errorf("validation state does not expose treasury")
		}
		got, err := provider.TreasuryValue()
		if err != nil {
			return err
		}
		if got != wantTreasury {
			return fmt.Errorf("treasury = %d, want %d", got, wantTreasury)
		}
		return nil
	}
	fixture.ls.currentEra = validationEra
	fixture.ls.activeEras = []eras.EraDesc{validationEra}
	fixture.ls.epochCache = []models.Epoch{fixture.currentEpoch}
	attachTestLiveSet(t, fixture.ls)
	fixture.ls.metrics.init(prometheus.NewRegistry())
	fixture.ls.publishSnapshotsLocked()

	validateAt := func(slot uint64) error {
		return fixture.ls.WithTxValidationSessionAtSlot(
			t.Context(),
			slot,
			func(
				validate func(
					lcommon.Transaction,
					map[utxoref.Key]struct{},
					map[utxoref.Key]lcommon.Utxo,
					*utxoref.StateOverlay,
				) error,
				_ func() bool,
				_ func(func() error) (bool, error),
			) error {
				return validate(
					&conway.ConwayTransaction{},
					nil,
					nil,
					nil,
				)
			},
		)
	}

	wantTreasury = oldTreasury
	require.NoError(t, validateAt(fixture.currentEpoch.StartSlot+99))
	wantTreasury = oldTreasury + donation
	require.NoError(t, validateAt(fixture.currentEpoch.StartSlot+100))
	require.Equal(
		t,
		2,
		validatorCalls,
		"the injected validator must run for both slot validations",
	)

	requireTreasuryValue(t, fixture.ls, nil, oldTreasury)
	nextEpoch, err := fixture.ls.ledgerDB().GetEpoch(
		fixture.currentEpoch.EpochId+1,
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, nextEpoch)
}

func TestValidateBlockReferenceScriptsUsesTickedSession(t *testing.T) {
	t.Parallel()

	fixture := newTreasuryRolloverFixture(t, 1_000)
	seedEmptyRewardBasisForRollover(
		t,
		fixture.db,
		fixture.currentEpoch,
		fixture.currentPParams,
	)
	fixture.ls.epochCache = []models.Epoch{fixture.currentEpoch}
	attachTestLiveSet(t, fixture.ls)
	fixture.ls.metrics.init(prometheus.NewRegistry())
	fixture.ls.publishSnapshotsLocked()

	blockAt := func(slot uint64) *conway.ConwayBlock {
		return &conway.ConwayBlock{
			BlockHeader: &conway.ConwayBlockHeader{
				BabbageBlockHeader: babbage.BabbageBlockHeader{
					Body: babbage.BabbageBlockHeaderBody{Slot: slot},
				},
			},
			TransactionBodies: []conway.ConwayTransactionBody{{
				TxReferenceInputs: cbor.NewSetType(
					[]shelley.ShelleyTransactionInput{{
						TxId: lcommon.NewBlake2b256(
							bytes.Repeat([]byte{7}, 32),
						),
					}},
					false,
				),
			}},
			TransactionWitnessSets: []conway.ConwayTransactionWitnessSet{{}},
		}
	}
	boundary := fixture.currentEpoch.StartSlot +
		uint64(fixture.currentEpoch.LengthInSlots)
	nextEpochEnd := boundary + uint64(
		fixture.ls.config.CardanoNodeConfig.ShelleyGenesis().EpochLength,
	)

	// A slot in the next epoch ticks across the boundary and passes.
	err := fixture.ls.ValidateBlockReferenceScripts(
		t.Context(),
		blockAt(boundary+1),
	)
	require.NoError(t, err)

	// Only a ticked view refuses a slot the ledger cannot reach from its
	// applied epoch in one boundary.
	err = fixture.ls.ValidateBlockReferenceScripts(
		t.Context(),
		blockAt(nextEpochEnd+1),
	)
	require.ErrorContains(t, err, "more than one epoch beyond")
}

// TestTxValidationSessionTicksTwoEraBoundary pins that the forger's tick
// follows the era the ledger decides for a boundary even when that crosses two
// eras. The ledger enters both scheduled eras at one boundary whether or not a
// block header announces the second, so a mempool validation session at a slot
// past the boundary must tick the same path the rollover takes.
func TestTxValidationSessionTicksTwoEraBoundary(t *testing.T) {
	t.Parallel()

	ls, block := newBoundaryEraLedger(t, boundaryEraCase{
		pparamsMajor:   8,
		enableDijkstra: true,
		configure: func(cfg *cardano.CardanoNodeConfig) {
			enabled := true
			cfg.ExperimentalHardForksEnabled = &enabled
			epoch := uint64(1)
			cfg.TestConwayHardForkAtEpoch = &epoch
			cfg.TestDijkstraHardForkAtEpoch = &epoch
		},
	})
	require.Equal(t, eras.BabbageEraDesc.Id, ls.currentEra.Id)
	attachTestLiveSet(t, ls)
	ls.metrics.init(prometheus.NewRegistry())
	phases := testutil.CollectAndCount(ls.metrics.epochRolloverPhaseDuration)

	err := ls.WithTxValidationSessionAtSlot(
		t.Context(),
		block.SlotNumber(),
		func(
			_ func(
				lcommon.Transaction,
				map[utxoref.Key]struct{},
				map[utxoref.Key]lcommon.Utxo,
				*utxoref.StateOverlay,
			) error,
			_ func() bool,
			_ func(func() error) (bool, error),
		) error {
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, phases, testutil.CollectAndCount(
		ls.metrics.epochRolloverPhaseDuration,
	), "the two-era validation tick recorded rollover phase metrics")
}

// TestValidateBlockReferenceScriptsUsesEnactedProtocolVersion pins that the
// aggregate reference-script check reads the parameters the boundary enacts.
// Under major 10 an output produced earlier in the block is absent from the
// aggregate UTxO, while major 11 adds it. A HardForkInitiation to major 11
// ratified in the ending epoch must therefore change the verdict on a block
// forged at the first slot of the next epoch and leave one in the ending epoch
// alone.
func TestValidateBlockReferenceScriptsUsesEnactedProtocolVersion(t *testing.T) {
	t.Parallel()

	fixture := newTreasuryRolloverFixture(t, 1_000)
	seedEmptyRewardBasisForRollover(
		t,
		fixture.db,
		fixture.currentEpoch,
		fixture.currentPParams,
	)
	action := &lcommon.HardForkInitiationGovAction{Type: 1}
	action.ProtocolVersion.Major = lcommon.ProtocolVersionVanRossem
	actionCbor, err := cbor.Encode(action)
	require.NoError(t, err)
	ratifiedEpoch := fixture.currentEpoch.EpochId
	ratifiedSlot := fixture.currentEpoch.StartSlot + 50
	proposal := &models.GovernanceProposal{
		TxHash:        bytes.Repeat([]byte{0x61}, 32),
		ActionType:    uint8(lcommon.GovActionTypeHardForkInitiation),
		ProposedEpoch: fixture.currentEpoch.EpochId,
		ExpiresEpoch:  fixture.currentEpoch.EpochId + 20,
		ReturnAddress: bytes.Repeat([]byte{0}, 29),
		AnchorURL:     "https://example.invalid/van-rossem",
		AnchorHash:    bytes.Repeat([]byte{0x62}, 32),
		GovActionCbor: actionCbor,
		AddedSlot:     fixture.currentEpoch.StartSlot + 1,
		RatifiedEpoch: &ratifiedEpoch,
		RatifiedSlot:  &ratifiedSlot,
	}
	require.NoError(t, seedDB(t, fixture.db).SetGovernanceProposal(
		t.Context(), proposal, nil,
	))
	fixture.ls.epochCache = []models.Epoch{fixture.currentEpoch}
	attachTestLiveSet(t, fixture.ls)
	fixture.ls.metrics.init(prometheus.NewRegistry())
	fixture.ls.publishSnapshotsLocked()

	blockAt := func(slot uint64) *conway.ConwayBlock {
		block := &conway.ConwayBlock{
			BlockHeader: &conway.ConwayBlockHeader{
				BabbageBlockHeader: babbage.BabbageBlockHeader{
					Body: babbage.BabbageBlockHeaderBody{Slot: slot},
				},
			},
			TransactionBodies: []conway.ConwayTransactionBody{{
				TxOutputs: []babbage.BabbageTransactionOutput{
					*additionalReferenceOutput(
						t,
						int(conway.MaxRefScriptSizePerBlock)+1,
					),
				},
			}},
			TransactionWitnessSets: []conway.ConwayTransactionWitnessSet{{}},
			InvalidTransactions:    []uint{},
		}
		produced := block.Transactions()[0].Hash()
		block.TransactionBodies = append(
			block.TransactionBodies,
			conway.ConwayTransactionBody{
				TxReferenceInputs: cbor.NewSetType(
					[]shelley.ShelleyTransactionInput{{
						TxId: produced,
					}},
					false,
				),
			},
		)
		block.TransactionWitnessSets = append(
			block.TransactionWitnessSets,
			conway.ConwayTransactionWitnessSet{},
		)
		return block
	}
	boundary := fixture.currentEpoch.StartSlot +
		uint64(fixture.currentEpoch.LengthInSlots)

	require.NoError(t, fixture.ls.ValidateBlockReferenceScripts(
		t.Context(),
		blockAt(boundary-1),
	), "the ending epoch still runs under the unenacted major")
	require.Error(t, fixture.ls.ValidateBlockReferenceScripts(
		t.Context(),
		blockAt(boundary+1),
	), "the next epoch runs under the enacted major")
}

// boundaryHookCalls counts the calls an epoch rollover makes into the
// snapshot manager through the ledger's boundary hooks.
type boundaryHookCalls struct {
	snapshot, stake, spo, stakeInputs, capture, discard, prepare int
}

func (c *boundaryHookCalls) total() int {
	return c.snapshot + c.stake + c.spo + c.stakeInputs +
		c.capture + c.discard + c.prepare
}

func (c *boundaryHookCalls) install(ls *LedgerState, deferred bool) {
	ls.SetEpochBoundarySnapshotHook(
		func(ledgerdb.Txn, event.EpochTransitionEvent) error {
			c.snapshot++
			return nil
		},
	)
	ls.SetEpochBoundarySnapshotStakeHook(
		func(ledgerdb.Txn, event.EpochTransitionEvent) error {
			c.stake++
			return nil
		},
	)
	ls.SetCurrentBoundarySPOStakeHook(
		func(
			ledgerdb.Txn,
			event.EpochTransitionEvent,
			uint,
		) ([]*models.PoolStakeSnapshot, error) {
			c.spo++
			return nil, nil
		},
	)
	ls.SetEpochBoundaryDeferredStakeInputsHook(
		func(ledgerdb.Txn) (func(ledgerdb.Txn) error, bool) {
			c.stakeInputs++
			return nil, false
		},
	)
	if !deferred {
		return
	}
	ls.SetDeferredEpochBoundarySnapshotHooks(
		func(ledgerdb.Txn, event.EpochTransitionEvent) (bool, error) {
			c.capture++
			return true, nil
		},
		func(uint64) { c.discard++ },
		func(ledgerdb.Txn, event.EpochTransitionEvent) error {
			return errors.New("unexpected resolve")
		},
		func(ledgerdb.Txn, event.EpochTransitionEvent) (
			DeferredBoundarySnapshot, error,
		) {
			c.prepare++
			return nil, errors.New("unexpected prepare")
		},
	)
}

// TestTxValidationSessionTickLeavesBoundaryStateUntouched pins that the
// validation-only tick of an epoch boundary never reaches the snapshot
// manager. Its hooks keep shared state (the deferred captures, the pending
// SNAP distribution, the staged reward inputs) that a tick landing after the
// real rollover committed would overwrite from post-POOLREAP state.
func TestTxValidationSessionTickLeavesBoundaryStateUntouched(t *testing.T) {
	t.Parallel()

	for _, deferred := range []bool{false, true} {
		t.Run(fmt.Sprintf("deferred=%t", deferred), func(t *testing.T) {
			t.Parallel()

			fixture := newTreasuryRolloverFixture(t, 1_000)
			ls := fixture.ls
			seedEmptyRewardBasisForRollover(
				t, fixture.db, fixture.currentEpoch, fixture.currentPParams,
			)
			ls.epochCache = []models.Epoch{fixture.currentEpoch}
			attachTestLiveSet(t, ls)
			ls.metrics.init(prometheus.NewRegistry())
			ls.publishSnapshotsLocked()
			var calls boundaryHookCalls
			calls.install(ls, deferred)

			// The same rollover without the tick flag reaches the hooks,
			// so a zero count below is not a hook that never fires here.
			errRollBack := errors.New("roll back")
			txn := fixture.db.Transaction(t.Context(), true)
			require.ErrorIs(t, txn.Do(func(txn *database.Txn) error {
				_, err := ls.processEpochRollover(
					t.Context(),
					txn,
					fixture.currentEpoch,
					ls.currentEra,
					ls.currentPParams,
				)
				require.NoError(t, err)
				return errRollBack
			}), errRollBack)
			require.NotZero(t, calls.total(),
				"a real rollover must call the boundary hooks")
			if deferred {
				require.NotZero(t, calls.capture)
			} else {
				require.NotZero(t, calls.stake)
				require.NotZero(t, calls.spo)
				require.NotZero(t, calls.snapshot)
			}
			calls = boundaryHookCalls{}
			phases := testutil.CollectAndCount(
				ls.metrics.epochRolloverPhaseDuration,
			)
			seq := ls.ratificationSeq.Load()

			boundary := fixture.currentEpoch.StartSlot +
				uint64(fixture.currentEpoch.LengthInSlots)
			require.NoError(t, ls.WithTxValidationSessionAtSlot(
				t.Context(),
				boundary,
				func(
					_ func(
						lcommon.Transaction,
						map[utxoref.Key]struct{},
						map[utxoref.Key]lcommon.Utxo,
						*utxoref.StateOverlay,
					) error,
					_ func() bool,
					_ func(func() error) (bool, error),
				) error {
					return nil
				},
			))

			require.Zero(t, calls.total(),
				"the validation tick called the boundary hooks: %+v", calls)
			require.Equal(t, seq, ls.ratificationSeq.Load(),
				"the validation tick scheduled a boundary job")
			require.Equal(t, phases, testutil.CollectAndCount(
				ls.metrics.epochRolloverPhaseDuration,
			), "the validation tick recorded rollover phase metrics")
		})
	}
}

func slotSessionFixture(t *testing.T) *treasuryRolloverFixture {
	t.Helper()
	fixture := newTreasuryRolloverFixture(t, 1_000)
	seedEmptyRewardBasisForRollover(
		t, fixture.db, fixture.currentEpoch, fixture.currentPParams,
	)
	fixture.ls.epochCache = []models.Epoch{fixture.currentEpoch}
	attachTestLiveSet(t, fixture.ls)
	fixture.ls.metrics.init(prometheus.NewRegistry())
	fixture.ls.publishSnapshotsLocked()
	return fixture
}

type validationSessionDB struct {
	ledgerdb.LedgerDB
	opens     int
	afterOpen func()
}

func (d *validationSessionDB) Begin(ctx context.Context, readWrite bool) ledgerdb.Txn {
	txn := d.LedgerDB.Begin(ctx, readWrite)
	d.opens++
	if d.afterOpen != nil {
		d.afterOpen()
	}
	return txn
}

func runSlotSession(
	ctx context.Context,
	ls *LedgerState,
	slot uint64,
) error {
	return ls.WithTxValidationSessionAtSlot(
		ctx,
		slot,
		func(
			_ func(
				lcommon.Transaction,
				map[utxoref.Key]struct{},
				map[utxoref.Key]lcommon.Utxo,
				*utxoref.StateOverlay,
			) error,
			_ func() bool,
			_ func(func() error) (bool, error),
		) error {
			return nil
		},
	)
}

// A slot inside the applied epoch needs no tick, so its session must not take
// the write connection that block application holds.
func TestTxValidationSessionWithinEpochDoesNotTakeWriter(t *testing.T) {
	t.Parallel()

	fixture := slotSessionFixture(t)
	ls := fixture.ls
	validationEra := eras.ConwayEraDesc
	validationEra.ValidateTxFunc = func(
		_ lcommon.Transaction,
		_ uint64,
		state lcommon.LedgerState,
		_ lcommon.ProtocolParameters,
	) error {
		_, err := state.(interface {
			TreasuryValue() (uint64, error)
		}).TreasuryValue()
		return err
	}
	ls.currentEra = validationEra
	ls.activeEras = []eras.EraDesc{validationEra}
	ls.publishSnapshotsLocked()
	writer := fixture.db.Transaction(t.Context(), true)
	defer writer.Rollback() //nolint:errcheck

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, ls.WithTxValidationSessionAtSlot(
		ctx,
		fixture.currentEpoch.StartSlot+99,
		func(
			validate func(
				lcommon.Transaction,
				map[utxoref.Key]struct{},
				map[utxoref.Key]lcommon.Utxo,
				*utxoref.StateOverlay,
			) error,
			_ func() bool,
			_ func(func() error) (bool, error),
		) error {
			return validate(&conway.ConwayTransaction{}, nil, nil, nil)
		},
	), "a same-epoch session must read while another writer is open")
}

// The ledger can publish a new generation, as a committed rollover does,
// between the session's snapshot and its write transaction; ticking the
// boundary over that state would apply it twice.
func TestTxValidationSessionTickRejectsSnapshotSupersededBeforeWriter(
	t *testing.T,
) {
	t.Parallel()

	fixture := slotSessionFixture(t)
	ls := fixture.ls
	db := &validationSessionDB{
		LedgerDB: ls.ledgerDB(),
		afterOpen: func() {
			ls.publishSnapshotsLocked()
		},
	}
	ls.ldb = db

	err := runSlotSession(
		t.Context(), ls, fixture.currentEpoch.StartSlot+100,
	)
	require.ErrorIs(t, err, ErrLeiosValidationParentSuperseded)
	require.Equal(t, 1, db.opens)

	// The same session without a generation change still ticks.
	db.afterOpen = nil
	require.NoError(t, runSlotSession(
		t.Context(), ls, fixture.currentEpoch.StartSlot+100,
	))
}

// A reference-script check whose snapshot went stale is dropped unjudged
// through the forger's state-changed sentinel, not reported as a defect in the
// block.
func TestValidateBlockReferenceScriptsMapsSupersededSnapshot(t *testing.T) {
	t.Parallel()

	fixture := slotSessionFixture(t)
	ls := fixture.ls
	ls.ldb = &validationSessionDB{
		LedgerDB: ls.ledgerDB(),
		afterOpen: func() {
			ls.publishSnapshotsLocked()
		},
	}
	err := ls.ValidateBlockReferenceScripts(
		t.Context(),
		refScriptBlockAt(fixture.currentEpoch.StartSlot+100),
	)
	require.ErrorIs(t, err, forging.ErrForgedBlockStateChanged)
}

func TestValidateBlockReferenceScriptsWithinEpochDoesNotTakeWriter(
	t *testing.T,
) {
	t.Parallel()

	fixture := slotSessionFixture(t)
	writer := fixture.db.Transaction(t.Context(), true)
	defer writer.Rollback() //nolint:errcheck

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, fixture.ls.ValidateBlockReferenceScripts(
		ctx,
		refScriptBlockAt(fixture.currentEpoch.StartSlot+99),
	))
}

func refScriptBlockAt(slot uint64) *conway.ConwayBlock {
	return &conway.ConwayBlock{
		BlockHeader: &conway.ConwayBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{Slot: slot},
			},
		},
		TransactionBodies: []conway.ConwayTransactionBody{{
			TxReferenceInputs: cbor.NewSetType(
				[]shelley.ShelleyTransactionInput{{
					TxId: lcommon.NewBlake2b256(bytes.Repeat([]byte{7}, 32)),
				}},
				false,
			),
		}},
		TransactionWitnessSets: []conway.ConwayTransactionWitnessSet{{}},
	}
}

func TestPreparedLeiosSelectionAcrossEpochBoundary(t *testing.T) {
	t.Parallel()

	for _, stagingFails := range []bool{false, true} {
		name := "positive fee uses the forecast epoch"
		if stagingFails {
			name = "account staging failure leaves the live ledger healthy"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const fee = uint64(200_000)
			f := newLeiosCertApplyFixtureWithTransactions(
				t, nil, pathSignerKey, []pathTx{{top: pathLevel{
					fields: map[uint]any{
						2: fee,
						4: []any{pathRegistration(pathSignerKey)},
					},
					funds: fee,
				}}},
			)
			f.storeOriginAndBlock(false)
			ls := f.ls
			cfg := ls.config.CardanoNodeConfig
			cfg.ShelleyGenesisHash = treasuryRolloverGenesisHash
			live := ls.config.UtxoSet.(UtxoSetReader)
			liveTip := ls.config.UtxoSet.(UtxoSetTipReader)
			rewards := ls.rewardBlocksReader(nil)
			require.NotNil(t, rewards)
			stagingFault := errors.New("account lookup failed during staging")
			var faults *SetFaultsForTest
			if stagingFails {
				faults = fxFaultedLedger(t, ls, SetFaultsForTest{})
			}
			var fatal error
			ls.config.FatalErrorFunc = func(err error) { fatal = err }

			consensus, publishedTip := ls.loadStateSnapshots()
			epoch := consensus.currentEpoch
			slot := epoch.StartSlot + uint64(epoch.LengthInSlots)
			nextEpoch := epoch.EpochId + 1
			epochsBefore, err := ls.ledgerDB().GetEpochs(nil)
			require.NoError(t, err)
			feesBefore, err := rewards.RewardBlocksEpoch(nextEpoch, nil)
			require.NoError(t, err)
			require.Zero(t, feesBefore.Fees)
			tipBefore, err := f.db.GetTip(nil)
			require.NoError(t, err)
			setTipBefore, found, err := liveTip.Tip()
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, tipBefore.Point, setTipBefore)
			require.Equal(t, fee, f.ebTx.Fee().Uint64())
			input := f.ebTx.Inputs()[0]
			inputID, inputIndex := input.Id().Bytes(), input.Index()
			inputBytes, found, err := live.Get(inputID, inputIndex)
			require.NoError(t, err)
			require.True(t, found)

			var stagingErr error
			receipt, err := ls.WithPreparedLeiosSelection(
				t.Context(),
				f.originHash,
				slot,
				func(
					validate func(
						[]byte,
						map[utxoref.Key]struct{},
						map[utxoref.Key]lcommon.Utxo,
					) (lcommon.Transaction, error),
					_ forging.TxRefScriptSizeFunc,
					admit func([]byte) error,
					_ func() bool,
				) error {
					raw := f.ebTxs[0]
					_, err := validate(
						raw,
						make(map[utxoref.Key]struct{}),
						make(map[utxoref.Key]lcommon.Utxo),
					)
					if err != nil {
						return err
					}
					if faults != nil {
						// The real transaction passed validation. Fail its
						// certificate's account read when staging applies it.
						faults.Account = stagingFault
						defer func() { faults.Account = nil }()
						stagingErr = admit(raw)
						// Selection still fails if the caller returns normally.
						return nil
					}
					if err := admit(raw); err != nil {
						return err
					}

					// Only this rollback-only session has an open writer.
					// Observe the fee in its overlay before the rollback.
					ls.utxoSetMu.Lock()
					var txn ledgerdb.Txn
					for stagedTxn := range ls.utxoSetBatches {
						txn = stagedTxn
					}
					batches := len(ls.utxoSetBatches)
					ls.utxoSetMu.Unlock()
					require.Equal(t, 1, batches)
					require.NotNil(t, txn)
					staged, err := ls.rewardBlocksView(rewards, txn, nextEpoch)
					require.NoError(t, err)
					require.Equal(t, fee, staged.Fees)
					return nil
				},
			)
			require.False(t, ls.utxoSetFailed.Load(),
				"rollback-only selection stopped the live set: %v", fatal,
			)
			require.NoError(t, fatal)
			if stagingFails {
				require.ErrorIs(t, stagingErr, stagingFault)
				require.ErrorIs(t, err, stagingFault)
				require.Nil(t, receipt)
			} else {
				require.NoError(t, err)
				prepared, ok := receipt.(forging.LeiosPreparationReceipt)
				require.True(t, ok, "expected a preparation receipt")
				require.True(t, prepared.StillValidForParent(
					t.Context(), f.originHash, slot,
				))
			}

			afterConsensus, afterTip := ls.loadStateSnapshots()
			require.Same(t, consensus, afterConsensus)
			require.Same(t, publishedTip, afterTip)
			epochsAfter, err := ls.ledgerDB().GetEpochs(nil)
			require.NoError(t, err)
			require.Equal(t, epochsBefore, epochsAfter)
			feesAfter, err := rewards.RewardBlocksEpoch(nextEpoch, nil)
			require.NoError(t, err)
			require.Equal(t, feesBefore, feesAfter)
			tipAfter, err := f.db.GetTip(nil)
			require.NoError(t, err)
			require.Equal(t, tipBefore, tipAfter)
			setTipAfter, found, err := liveTip.Tip()
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, setTipBefore, setTipAfter)
			afterInput, found, err := live.Get(inputID, inputIndex)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, inputBytes, afterInput)
			_, found, err = live.Get(f.ebTx.Hash().Bytes(), 0)
			require.NoError(t, err)
			require.False(t, found, "forecast output reached the live set")
			_, found, err = ls.ledgerDB().GetTransactionSlotByHash(
				t.Context(), f.ebTx.Hash().Bytes(), nil,
			)
			require.NoError(t, err)
			require.False(t, found, "forecast transaction must not be recorded")
		})
	}
}

type validationRollbackFaultDB struct {
	ledgerdb.LedgerDB
	fault error
}

func (d validationRollbackFaultDB) Run(
	txn ledgerdb.Txn,
	fn func(ledgerdb.Txn) error,
) error {
	err := d.LedgerDB.Run(txn, fn)
	if errors.Is(err, errRollbackLedgerValidationSession) {
		// The backend rolled back. Model the adapter reporting a rollback
		// fault alongside the error that requested it.
		return errors.Join(err, d.fault)
	}
	return err
}

func TestTxValidationSessionPreservesRollbackFault(t *testing.T) {
	t.Parallel()

	f := slotSessionFixture(t)
	wantErr := errors.New("validation rollback failed")
	f.ls.ldb = validationRollbackFaultDB{
		LedgerDB: f.ls.ledgerDB(),
		fault:    wantErr,
	}
	slot := f.currentEpoch.StartSlot + uint64(f.currentEpoch.LengthInSlots)
	require.ErrorIs(t, runSlotSession(t.Context(), f.ls, slot), wantErr)
}
