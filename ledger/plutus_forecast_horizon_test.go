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
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	omockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The Plutus V3 spends of the Amaru ledger corpus scenarios
// 00425-fail-upper-validity-bound-at-forecast-horizon-with-plutus-redeemer and
// 00426-pass-upper-validity-bound-one-slot-before-forecast-horizon-with-plutus-redeemer.
// Both are validated at slot 0 of a single Conway era whose epochs are 432000
// one-second slots, with a 129600-slot stability window. The safe zone from
// the tip's successor ends at slot 129601, which snaps up to the epoch 1
// boundary, so the forecast horizon is slot 432000, exclusive.
const (
	conwayHorizonTxAtHorizonHex = "84bf00d90102818258201111111111111111111111111111111111111111111111111111111111111111000181bf00581d6093c191b1094746961f6f00fba27f3d8eff6a66490baf806d4e179fd8011a00958940ff021a00030d40031a000697800b58200ddcceb08dbb394c29ef7fa4c16f8e738daf1333cafe4d28ba9e0f67aeaf97bb0dd9010281825820222222222222222222222222222222222222222222222222222222222222222200ffa300d90102818258202152f8d19b791d24453242e15f2eab6cb7cffa7b6a5ed30097960e069881db12584094f656f2bf7a1a4e64c57ef5c150ca121769111b6d0f8de72e999ba86d0ef9f2cdc4a8c7348785ffd302806a8506c0cf8300a4990b0b55bcea67e89b16ca850707d90102814645010100249905a18200008200821907d01a000f4240f5f6"
	conwayHorizonTxBeforeHex    = "84bf00d90102818258201111111111111111111111111111111111111111111111111111111111111111000181bf00581d6093c191b1094746961f6f00fba27f3d8eff6a66490baf806d4e179fd8011a00958940ff021a00030d40031a0006977f0b58200ddcceb08dbb394c29ef7fa4c16f8e738daf1333cafe4d28ba9e0f67aeaf97bb0dd9010281825820222222222222222222222222222222222222222222222222222222222222222200ffa300d90102818258202152f8d19b791d24453242e15f2eab6cb7cffa7b6a5ed30097960e069881db125840f021dd3eb76e22efa34113c74b2b26b850c5a6ee30b4b7547a9051d190b619d35efcee7c161f532abc149e574417b24ac75b2437d237f2c66524710a8499f60807d90102814645010100249905a18200008200821907d01a000f4240f5f6"

	conwayHorizonSlot  = 432_000
	conwayHorizonEpoch = 432_000
)

var conwayHorizonSystemStart = time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC)

// conwayHorizonLedgerState is a ledger with one Conway era from slot 0 and
// its published tip at slot 0, the era history the corpus scenarios use.
func conwayHorizonLedgerState(t testing.TB) *LedgerState {
	t.Helper()
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(t, loadByronGenesisForTest(t, cfg, strings.NewReader(`{
		"blockVersionData": { "slotDuration": "20000" },
		"protocolConsts": { "k": 2160 }
	}`)))
	require.NoError(t, completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(strings.NewReader(`{
		"activeSlotsCoeff": 0.05,
		"networkId": "Testnet",
		"networkMagic": 1,
		"securityParam": 2160,
		"slotLength": 1,
		"epochLength": 432000,
		"systemStart": "2022-06-01T00:00:00Z"
	}`)))
	ls := &LedgerState{
		epochCache: []models.Epoch{{
			EpochId:       0,
			EraId:         eras.ConwayEraDesc.Id,
			StartSlot:     0,
			SlotLength:    1_000,
			LengthInSlots: conwayHorizonEpoch,
		}},
		currentEra: eras.ConwayEraDesc,
		currentTip: ochainsync.Tip{
			Point: ocommon.NewPoint(0, []byte("tip-at-slot-0")),
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            testLogger(),
		},
	}
	ls.publishSnapshotsLocked()
	return ls
}

func conwayHorizonTx(t testing.TB, txHex string) *conway.ConwayTransaction {
	t.Helper()
	raw, err := hex.DecodeString(txHex)
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	require.NotEmpty(t, tx.WitnessSet.Redeemers().Iter(),
		"the OutsideForecast check applies only with redeemers")
	return tx
}

// TestConwayPlutusForecastHorizonBoundary runs the two corpus transactions
// through the views mempool validation and block application hand to the
// Conway rules, and through the unmodified Conway validator with each view.
// The validator's other rules also fail on these transactions, whose inputs
// are not in the ledger, so the cases look only for OutsideForecast.
//
// cardano-ledger rejects the bound at the horizon and accepts the one a slot
// before. Its own OutsideForecast check cannot fire after Alonzo: it extends
// the epoch info linearly from the validated slot
// (Cardano.Ledger.Alonzo.Rules.Utxo.validateOutsideForecast). The rejection
// comes from the Plutus script context, which Babbage's LEDGERS rule, reused
// by Conway, builds through the bounded epoch info, so translating the bound
// fails with TimeTranslationPastHorizon (Cardano.Ledger.Alonzo.Plutus.TxInfo).
// Dingo rejects the same transaction through OutsideForecast instead; see
// SlotTimeConverter.SlotToTimeExtendedFrom.
func TestConwayPlutusForecastHorizonBoundary(t *testing.T) {
	t.Parallel()

	type probe struct {
		slot      uint64
		upperTime time.Time
		upperErr  error
		ruleErr   error
	}
	paths := []struct {
		name string
		run  func(t *testing.T, ls *LedgerState, era eras.EraDesc, tx lcommon.Transaction) error
	}{
		{
			name: "ValidateTx",
			run: func(t *testing.T, ls *LedgerState, era eras.EraDesc, tx lcommon.Transaction) error {
				ls.db = newTestDB(t)
				fxAttachLedgerDB(t, ls)
				ls.metrics.init(prometheus.NewRegistry())
				ls.currentEpoch = ls.epochCache[0]
				ls.currentPParams = &conway.ConwayProtocolParameters{
					ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
						Major: 10,
					},
				}
				ls.currentEra = era
				ls.activeEras = []eras.EraDesc{era}
				ls.publishSnapshotsLocked()
				return ls.ValidateTx(tx)
			},
		},
		{
			name: "ledgerProcessBlock",
			run: func(t *testing.T, ls *LedgerState, era eras.EraDesc, _ lcommon.Transaction) error {
				db := newTestDB(t)
				ls.db = db
				fxAttachLedgerDB(t, ls)
				ls.activeEras = []eras.EraDesc{era}
				blocks, err := omockfixtures.GenerateConwayChain(
					1,
					lcommon.Blake2b256{},
					1,
					1,
					1,
				)
				require.NoError(t, err)
				block, ok := blocks[0].(*conway.ConwayBlock)
				require.True(t, ok)
				block.TransactionBodies = []conway.ConwayTransactionBody{{}}
				block.TransactionWitnessSets = []conway.ConwayTransactionWitnessSet{
					{},
				}
				pparams := &conway.ConwayProtocolParameters{
					ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
						Major: 10,
					},
					MaxBlockBodySize:   100_000,
					MaxBlockHeaderSize: 100_000,
				}
				return db.Transaction(context.Background(), true).
					Do(func(txn *database.Txn) error {
						_, err := ls.ledgerProcessBlock(context.Background(),
							txn,
							ocommon.NewPoint(1, block.Hash().Bytes()),
							block,
							true,
							false,
							false,
							nil,
							envelopeParent{slot: 0, blockNumber: 0},
							&database.BlockIngestionResult{},
							era,
							pparams,
							nil,
							0,
							0,
							false,
						)
						return err
					})
			},
		},
	}
	cases := []struct {
		name       string
		txHex      string
		upperBound uint64
		reject     bool
	}{
		{
			name:       "upper bound at the horizon",
			txHex:      conwayHorizonTxAtHorizonHex,
			upperBound: conwayHorizonSlot,
			reject:     true,
		},
		{
			name:       "upper bound one slot before the horizon",
			txHex:      conwayHorizonTxBeforeHex,
			upperBound: conwayHorizonSlot - 1,
		},
	}
	for _, path := range paths {
		for _, tc := range cases {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()

				tx := conwayHorizonTx(t, tc.txHex)
				upper, present := lcommon.TransactionValidityIntervalUpperBound(tx)
				require.True(t, present)
				require.Equal(t, tc.upperBound, upper)

				ls := conwayHorizonLedgerState(t)
				// Premise: the era history from the tip ends at the horizon.
				sum, err := ls.HardForkSummary()
				require.NoError(t, err)
				current := sum.CurrentEra()
				require.NotNil(t, current)
				require.NotNil(t, current.End)
				require.Equal(t, uint64(conwayHorizonSlot), current.End.Slot)

				var got *probe
				validateConway := eras.ConwayEraDesc.ValidateTxFunc
				era := eras.ConwayEraDesc
				era.ValidateTxFunc = func(
					_ lcommon.Transaction,
					slot uint64,
					view lcommon.LedgerState,
					pp lcommon.ProtocolParameters,
				) error {
					p := &probe{slot: slot}
					p.upperTime, p.upperErr = view.SlotToTime(upper)
					p.ruleErr = validateConway(tx, slot, view, pp)
					got = p
					return errHorizonProbeDone
				}
				require.ErrorIs(t, path.run(t, ls, era, tx), errHorizonProbeDone)
				require.NotNil(t, got)

				if tc.reject {
					require.ErrorIs(t, got.upperErr, hardfork.ErrPastHorizon,
						"a Conway view must not extend past the horizon")
					var outsideForecast *lcommon.OutsideForecastError
					require.ErrorAs(t, got.ruleErr, &outsideForecast)
					assert.Equal(t, uint64(conwayHorizonSlot), outsideForecast.Slot)
					assert.Equal(t,
						lcommon.OutsideForecastTypeConway,
						outsideForecast.Type,
					)
					return
				}
				require.NoError(t, got.upperErr)
				assert.Equal(t,
					conwayHorizonSystemStart.Add(
						time.Duration(conwayHorizonSlot-1)*time.Second,
					).Unix(),
					got.upperTime.Unix(),
				)
				var outsideForecast *lcommon.OutsideForecastError
				assert.NotErrorAs(t, got.ruleErr, &outsideForecast)
			})
		}
	}
}
