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

package eras

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/blinklabs-io/plutigo/syn"
	"github.com/stretchr/testify/require"
)

// TestValidateTxDijkstraRejectsParameterChangeProtocolVersion is the
// Dijkstra analogue of TestValidateTxConwayRejectsParameterChangeProtocolVersion,
// through the production ValidateTxDijkstra entry point.
func TestValidateTxDijkstraRejectsParameterChangeProtocolVersion(t *testing.T) {
	originalRules := dijkstraPhase1UtxoValidationRules
	dijkstraPhase1UtxoValidationRules = nil
	t.Cleanup(func() { dijkstraPhase1UtxoValidationRules = originalRules })

	tx := &mockConwayFeeTx{
		mockFeeTx: mockFeeTx{witnesses: &mockWitnessSet{}},
		proposalProcedures: []lcommon.ProposalProcedure{
			dijkstraParameterChangeProposal(
				&lcommon.ProtocolParametersProtocolVersion{
					Major: gdijkstra.MinProtocolVersionDijkstra,
				},
			),
		},
	}
	err := ValidateTxDijkstra(
		tx,
		0,
		newMockLedgerState(),
		&gdijkstra.DijkstraProtocolParameters{
			ConwayProtocolParameters: *conwayDivergencePparams(),
		},
	)
	var protocolVersionErr ParameterChangeProtocolVersionError
	require.ErrorAs(t, err, &protocolVersionErr)
}

// TestPParamsUpdateDijkstraIgnoresProtocolVersion is the Dijkstra analogue
// of TestPParamsUpdateConwayIgnoresProtocolVersion.
func TestPParamsUpdateDijkstraIgnoresProtocolVersion(t *testing.T) {
	current := &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra,
			},
		},
	}
	minFeeA := uint(500)
	updated, err := PParamsUpdateDijkstra(
		current,
		gdijkstra.DijkstraProtocolParameterUpdate{
			MinFeeA: &minFeeA,
			ProtocolVersion: &lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra + 1,
			},
		},
	)
	require.NoError(t, err)
	dijkstraUpdated, ok := updated.(*gdijkstra.DijkstraProtocolParameters)
	require.True(t, ok)
	require.Equal(
		t,
		uint(gdijkstra.MinProtocolVersionDijkstra),
		dijkstraUpdated.ProtocolVersion.Major,
		"ParameterChange must not move protocol version",
	)
	require.Equal(
		t,
		minFeeA,
		dijkstraUpdated.MinFeeA,
		"other fields must still apply",
	)
}

func (s *pastHorizonLedgerState) SlotToTime(
	slot uint64,
) (time.Time, error) {
	s.slotToTimeCalls++
	if slot >= s.horizonSlot {
		return time.Time{}, hardfork.ErrPastHorizon
	}
	// #nosec G115 -- test slots are small
	return time.Unix(int64(slot), 0), nil
}

// uplcProgramVersion110 is UPLC program version 1.1.0, the version Plutus V3
// and V4 scripts are encoded with.
var uplcProgramVersion110 = lang.LanguageVersion{1, 1, 0}

func newDijkstraGuardingValidityOutcomeTx(
	t *testing.T,
	valid bool,
	version lang.LanguageVersion,
	scriptFails bool,
	exUnits lcommon.ExUnits,
) *gdijkstra.DijkstraTransaction {
	t.Helper()
	program := &syn.Program[syn.DeBruijn]{
		// The UPLC program version is not the ledger language version. Plutus
		// V3 and V4 scripts carry UPLC 1.1.0; lang.LanguageVersionV3/V4
		// ({1,2,0} and {1,3,0}) select the cost model and are not valid
		// program versions.
		Version: uplcProgramVersion110,
		Term: &syn.Lambda[syn.DeBruijn]{
			Body: &syn.Constant{Con: &syn.Unit{}},
		},
	}
	flatProgram, err := syn.Encode(program)
	require.NoError(t, err)
	scriptBytes, err := cbor.Encode(flatProgram)
	require.NoError(t, err)
	if scriptFails {
		// The deliberately malformed Flat payload reaches the concrete Dijkstra
		// guarding evaluator and is reported as PlutusScriptFailedError.
		scriptBytes = []byte{0x41, 0x00}
	}

	var script lcommon.Script
	var subTxWitnesses gdijkstra.DijkstraTransactionWitnessSet
	switch version {
	case lang.LanguageVersionV3:
		plutusScript := lcommon.PlutusV3Script(scriptBytes)
		script = plutusScript
		subTxWitnesses.WsPlutusV3Scripts = cbor.NewSetType(
			[]lcommon.PlutusV3Script{plutusScript},
			false,
		)
	case lang.LanguageVersionV4:
		plutusScript := lcommon.PlutusV4Script(scriptBytes)
		script = plutusScript
		subTxWitnesses.WsPlutusV4Scripts = cbor.NewSetType(
			[]lcommon.PlutusV4Script{plutusScript},
			false,
		)
	default:
		t.Fatalf("unsupported guarding script version %v", version)
	}

	return &gdijkstra.DijkstraTransaction{
		Body: gdijkstra.DijkstraTransactionBody{
			TxGuards: &gdijkstra.DijkstraGuards{
				Credentials: []lcommon.Credential{{
					CredType:   lcommon.CredentialTypeScriptHash,
					Credential: script.Hash(),
				}},
			},
			TxSubTransactions: cbor.NewSetType(
				[]gdijkstra.DijkstraSubTransaction{{
					WitnessSet: subTxWitnesses,
				}},
				false,
			),
		},
		WitnessSet: gdijkstra.DijkstraTransactionWitnessSet{
			WsRedeemers: gdijkstra.DijkstraRedeemers{
				Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
					{Tag: lcommon.RedeemerTagGuarding, Index: 0}: {
						Data:    lcommon.Datum{Data: data.NewConstr(0)},
						ExUnits: exUnits,
					},
				},
			},
		},
		TxIsValid: valid,
	}
}

// dijkstraValidityOutcomePParams supplies real Preview epoch-672 cost models.
// plutigo costs every parameter missing from a supplied list at
// math.MaxInt64, as plutus-ledger-api does, so an empty CostModels map makes
// the first CEK machine step exhaust any budget. PlutusV4 reuses the PlutusV3
// list: its machine-step parameters are costed, and the builtins it leaves at
// MaxInt64 are never called by these scripts.
func dijkstraValidityOutcomePParams(
	t *testing.T,
) *gdijkstra.DijkstraProtocolParameters {
	t.Helper()
	var costModels struct {
		PlutusV1 []int64 `json:"PlutusV1"`
		PlutusV2 []int64 `json:"PlutusV2"`
		PlutusV3 []int64 `json:"PlutusV3"`
	}
	require.NoError(t, json.Unmarshal(
		readErasFixture(t, previewConwayCostModels),
		&costModels,
	))
	return &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra,
			},
			CostModels: map[uint][]int64{
				0: costModels.PlutusV1,
				1: costModels.PlutusV2,
				2: costModels.PlutusV3,
				3: costModels.PlutusV3,
			},
		},
	}
}

func TestValidateTxDijkstraRequiresDeclaredValidityToMatchGuardingExecution(
	t *testing.T,
) {
	originalPhase1 := dijkstraPhase1UtxoValidationRules
	dijkstraPhase1UtxoValidationRules = nil
	t.Cleanup(func() { dijkstraPhase1UtxoValidationRules = originalPhase1 })

	// A Plutus V1-V3 context cannot carry a script-hash guard, so a V3
	// guard fails context construction, a phase-2 validation failure,
	// whatever the declared validity and the script's outcome.
	t.Run("Plutus V3", func(t *testing.T) {
		for _, declaredValid := range []bool{true, false} {
			for _, scriptFails := range []bool{true, false} {
				tx := newDijkstraGuardingValidityOutcomeTx(
					t,
					declaredValid,
					lang.LanguageVersionV3,
					scriptFails,
					lcommon.ExUnits{Steps: 10_000_000, Memory: 10_000_000},
				)
				err := ValidateTxDijkstra(
					tx,
					0,
					newMockLedgerState(),
					dijkstraValidityOutcomePParams(t),
				)
				var construction lcommon.ScriptContextConstructionError
				require.ErrorAsf(
					t, err, &construction,
					"declared valid %t, script fails %t",
					declaredValid, scriptFails,
				)
			}
		}
	})

	for _, scriptVersion := range []struct {
		name    string
		version lang.LanguageVersion
	}{
		{name: "Plutus V4", version: lang.LanguageVersionV4},
	} {
		t.Run(scriptVersion.name, func(t *testing.T) {
			for _, outcome := range []struct {
				name          string
				declaredValid bool
				scriptFails   bool
				exUnits       lcommon.ExUnits
				assert        func(*testing.T, error)
			}{
				{
					name:          "declared valid and script passes",
					declaredValid: true,
					scriptFails:   false,
					exUnits: lcommon.ExUnits{
						Steps: 10_000_000, Memory: 10_000_000,
					},
					assert: func(t *testing.T, err error) { require.NoError(t, err) },
				},
				{
					name:          "declared invalid and script fails",
					declaredValid: false,
					scriptFails:   true,
					exUnits:       lcommon.ExUnits{Steps: 10_000_000, Memory: 10_000_000},
					assert:        func(t *testing.T, err error) { require.NoError(t, err) },
				},
				{
					name:          "declared valid and script fails",
					declaredValid: true,
					scriptFails:   true,
					exUnits:       lcommon.ExUnits{Steps: 10_000_000, Memory: 10_000_000},
					assert: func(t *testing.T, err error) {
						var scriptErr conway.PlutusScriptFailedError
						require.ErrorAs(t, err, &scriptErr)
						requireDijkstraPlutusFailureReconstruction(t, err)
					},
				},
				{
					name:          "declared invalid and script passes",
					declaredValid: false,
					scriptFails:   false,
					exUnits: lcommon.ExUnits{
						Steps: 10_000_000, Memory: 10_000_000,
					},
					assert: func(t *testing.T, err error) {
						require.ErrorContains(
							t,
							err,
							"declared invalid but Plutus scripts succeeded",
						)
					},
				},
			} {
				t.Run(outcome.name, func(t *testing.T) {
					tx := newDijkstraGuardingValidityOutcomeTx(
						t,
						outcome.declaredValid,
						scriptVersion.version,
						outcome.scriptFails,
						outcome.exUnits,
					)
					err := ValidateTxDijkstra(
						tx,
						0,
						newMockLedgerState(),
						dijkstraValidityOutcomePParams(t),
					)
					outcome.assert(t, err)
				})
			}
		})
	}
}

func TestValidateTxDijkstraDoesNotTreatPhase1FailureAsPhase2Failure(
	t *testing.T,
) {
	originalPhase1 := dijkstraPhase1UtxoValidationRules
	phase1Sentinel := errors.New("Dijkstra phase-1 sentinel")
	dijkstraPhase1UtxoValidationRules = []indexedUtxoValidationRule{{
		index: 0,
		validationFunc: func(
			lcommon.Transaction,
			uint64,
			lcommon.LedgerState,
			lcommon.ProtocolParameters,
		) error {
			return phase1Sentinel
		},
	}}
	t.Cleanup(func() { dijkstraPhase1UtxoValidationRules = originalPhase1 })

	tx := newDijkstraGuardingValidityOutcomeTx(
		t,
		false,
		lang.LanguageVersionV4,
		true,
		lcommon.ExUnits{},
	)
	err := ValidateTxDijkstra(
		tx,
		0,
		newMockLedgerState(),
		dijkstraValidityOutcomePParams(t),
	)
	require.ErrorIs(t, err, phase1Sentinel)
}

func dijkstraInvalidStartupCost(t *testing.T, version lang.LanguageVersion, model []int64) []int64 {
	t.Helper()
	index := slices.Index(lang.GetParamNamesForVersion(version), "cekStartupCost-exBudgetCPU")
	require.GreaterOrEqual(t, index, 0)
	require.Less(t, index, len(model))
	invalid := slices.Clone(model)
	invalid[index] = -1
	return invalid
}

func decodeDijkstraValidityOutcomeTx(t *testing.T, tx *gdijkstra.DijkstraTransaction) *gdijkstra.DijkstraTransaction {
	t.Helper()
	raw, err := cbor.Encode(tx)
	require.NoError(t, err)
	decoded, err := gdijkstra.NewDijkstraTransactionFromCbor(raw)
	require.NoError(t, err)
	return decoded
}

func TestValidateTxDijkstraKeepsEvalContextFailuresLocal(t *testing.T) {
	// The minimal guarding transaction isolates phase 2 from UTXO rules.
	disablePhase1RulesForTest(t)
	tx := newDijkstraGuardingValidityOutcomeTx(
		t,
		true,
		lang.LanguageVersionV3,
		false,
		lcommon.ExUnits{Steps: 1, Memory: 1},
	)
	pp := dijkstraValidityOutcomePParams(t)
	pp.CostModels = map[uint][]int64{2: dijkstraInvalidStartupCost(t, lang.LanguageVersionV3, pp.CostModels[2])}
	err := ValidateTxDijkstra(decodeDijkstraValidityOutcomeTx(t, tx), 0, newMockLedgerState(), pp)
	require.ErrorContains(t, err, "build Plutus V3 evaluation context")
	require.ErrorContains(t, err, "cekStartupCost-exBudgetCPU is -1")
	require.ErrorAs(t, err, new(*localRuleValidationError))
	require.False(t, IsSemanticRuleValidationError(err))
}

// An unused language's malformed cost model must not reject a transaction
// whose needed scripts all use another language, including when an input or
// reference input merely carries an unexecuted script of the unused language.
func TestValidateTxDijkstraIgnoresUnusedMalformedCostModel(t *testing.T) {
	// Not parallel because the phase-1 validation rules are replaced.
	disablePhase1RulesForTest(t)
	spendIn := shelley.MustNewShelleyTransactionInput(
		"a228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee11", 0,
	)
	refIn := shelley.MustNewShelleyTransactionInput(
		"b228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee22", 0,
	)
	unusedV1Output := func() babbage.BabbageTransactionOutput {
		return babbage.BabbageTransactionOutput{
			OutputAddress: newTestKeyAddress(t),
			OutputAmount:  mary.MaryTransactionOutputValue{Amount: 2_000_000},
			TxOutScriptRef: &lcommon.ScriptRef{
				Type:   lcommon.ScriptRefTypePlutusV1,
				Script: lcommon.PlutusV1Script([]byte{0x01, 0x02}),
			},
		}
	}
	tests := []struct {
		name  string
		setup func(*gdijkstra.DijkstraTransaction, *mockLedgerState)
	}{
		{name: "witness scripts only", setup: func(
			*gdijkstra.DijkstraTransaction, *mockLedgerState,
		) {
		}},
		{name: "unused reference script on reference input", setup: func(
			tx *gdijkstra.DijkstraTransaction, ls *mockLedgerState,
		) {
			ls.addUtxo(refIn, unusedV1Output())
			tx.Body.TxReferenceInputs = cbor.NewSetType(
				[]shelley.ShelleyTransactionInput{refIn},
				false,
			)
		}},
		{name: "unused reference script on spent input", setup: func(
			tx *gdijkstra.DijkstraTransaction, ls *mockLedgerState,
		) {
			ls.addUtxo(spendIn, unusedV1Output())
			tx.Body.TxInputs = conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{spendIn},
			)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tx := newDijkstraGuardingValidityOutcomeTx(
				t,
				true,
				lang.LanguageVersionV4,
				false,
				lcommon.ExUnits{Steps: 1_000_000, Memory: 1_000_000},
			)
			ls := newMockLedgerState()
			tc.setup(tx, ls)
			pp := dijkstraValidityOutcomePParams(t)
			pp.CostModels[0] = dijkstraInvalidStartupCost(t, lang.LanguageVersionV1, pp.CostModels[0])
			require.NoError(t, ValidateTxDijkstra(decodeDijkstraValidityOutcomeTx(t, tx), 0, ls, pp))
		})
	}
}

// TestValidateTxDijkstraSkipPhase2StillValidatesRequiredRedeemers pins the
// Dijkstra phase-1 boundary through Dingo's production entry point. Historical
// replay may skip script execution, but a reference-script spend must still
// carry its required redeemer.
func TestValidateTxDijkstraSkipPhase2StillValidatesRequiredRedeemers(
	t *testing.T,
) {
	requiredRedeemerIndex := noUtxoValidationRuleIndex
	for index, descriptor := range gdijkstra.UtxoValidationRuleDescriptors() {
		if descriptor.Id == lcommon.UtxoValidationRuleRequiredRedeemers {
			requiredRedeemerIndex = index
			break
		}
	}
	require.NotEqual(
		t,
		noUtxoValidationRuleIndex,
		requiredRedeemerIndex,
		"Dijkstra must declare the required-redeemer rule",
	)

	var requiredRedeemerRule *indexedUtxoValidationRule
	for _, rule := range dijkstraPhase1UtxoValidationRules {
		if rule.index == requiredRedeemerIndex {
			ruleCopy := rule
			requiredRedeemerRule = &ruleCopy
			break
		}
	}
	require.NotNil(
		t,
		requiredRedeemerRule,
		"Dijkstra phase-1 validation must retain the required-redeemer rule",
	)

	originalPhase1 := dijkstraPhase1UtxoValidationRules
	dijkstraPhase1UtxoValidationRules = []indexedUtxoValidationRule{
		*requiredRedeemerRule,
	}
	t.Cleanup(func() { dijkstraPhase1UtxoValidationRules = originalPhase1 })

	plutusScript := lcommon.PlutusV1Script{0x01, 0x02, 0x03}
	scriptAddr := newTestScriptAddress(t, plutusScript)
	spendInput := shelley.MustNewShelleyTransactionInput(
		"6666666666666666666666666666666666666666666666666666666666666666",
		0,
	)
	ls := newMockLedgerState()
	ls.skipPhase2Validation = true
	ls.addUtxo(
		spendInput,
		testAddressScriptOutput{
			testOutput: newTestOutput(1_000),
			addr:       scriptAddr,
			scriptRef:  plutusScript,
		},
	)

	newTx := func() *gdijkstra.DijkstraTransaction {
		return &gdijkstra.DijkstraTransaction{
			Body: gdijkstra.DijkstraTransactionBody{
				TxInputs: conway.NewConwayTransactionInputSet(
					[]shelley.ShelleyTransactionInput{spendInput},
				),
			},
			TxIsValid: true,
		}
	}

	t.Run("missing redeemer", func(t *testing.T) {
		err := ValidateTxDijkstra(
			newTx(),
			0,
			ls,
			dijkstraValidityOutcomePParams(t),
		)
		var missing lcommon.MissingRedeemerForScriptError
		require.ErrorAs(t, err, &missing)
		require.Equal(t, plutusScript.Hash(), missing.ScriptHash)
		require.Equal(t, lcommon.RedeemerTagSpend, missing.Tag)
		require.Equal(t, uint32(0), missing.Index)
	})

	t.Run("matching redeemer", func(t *testing.T) {
		tx := newTx()
		tx.WitnessSet = gdijkstra.DijkstraTransactionWitnessSet{
			WsRedeemers: gdijkstra.DijkstraRedeemers{
				Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
					{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
						ExUnits: lcommon.ExUnits{Steps: 1, Memory: 1},
					},
				},
			},
		}
		require.NoError(t, ValidateTxDijkstra(
			tx,
			0,
			ls,
			dijkstraValidityOutcomePParams(t),
		))
	})
}

func (t *declaredValidityConwayTx) IsValid() bool {
	return t.valid
}

func (r *validityOutcomeRedeemers) Value(
	idx uint,
	tag lcommon.RedeemerTag,
) lcommon.RedeemerValue {
	for _, entry := range r.entries {
		if entry.key.Index == uint32(idx) && entry.key.Tag == tag {
			return withRedeemerData(entry.val)
		}
	}
	return withRedeemerData(lcommon.RedeemerValue{})
}

func (m *mockConwayFeeTxV3) CurrentTreasuryValue() *big.Int {
	return nil
}

func (m *mockConwayFeeTxV3) Donation() *big.Int {
	return nil
}

// disablePhase1RulesForTest replaces every era's phase-1 UTXO validation
// rule table with nil for the duration of t, restoring the originals on
// cleanup. Mirrors TestValidateTxRequiresDeclaredValidityToMatchExecution's
// setup: these tests exercise only the phase-2 ErrNoCostModelForPlutusV2
// check, not the full phase-1 rule suite, which needs a much more complete
// (fee/TTL/deposit-correct) transaction than these fixtures build.
func disablePhase1RulesForTest(t *testing.T) {
	t.Helper()
	origBabbage := babbageUtxoValidationRules
	origConwayAll := conwayUtxoValidationRules
	origConwayPhase1 := conwayPhase1UtxoValidationRules
	origDijkstra := dijkstraPhase1UtxoValidationRules
	t.Cleanup(func() {
		babbageUtxoValidationRules = origBabbage
		conwayUtxoValidationRules = origConwayAll
		conwayPhase1UtxoValidationRules = origConwayPhase1
		dijkstraPhase1UtxoValidationRules = origDijkstra
	})
	babbageUtxoValidationRules = nil
	conwayUtxoValidationRules = nil
	conwayPhase1UtxoValidationRules = nil
	dijkstraPhase1UtxoValidationRules = nil
}

// dijkstraSyntheticV2Tx returns a minimal lcommon.Transaction -- not a
// concrete *gdijkstra.DijkstraTransaction -- witnessing a PlutusV2 script.
// dijkstraSyntheticV2CostModelGuard's version detection
// (gdijkstra.UtxoValidateCostModelsPresent's usedPlutusVersions) falls back
// to a plain witness-set scan for any non-concrete transaction type, so this
// avoids needing a fully-shaped Dijkstra transaction with real spend/redeemer
// wiring just to prove the guard fires.
func dijkstraSyntheticV2Tx() *mockConwayFeeTx {
	return &mockConwayFeeTx{
		mockFeeTx: mockFeeTx{
			witnesses: &mockWitnessSet{
				plutusV2Scripts: []lcommon.PlutusV2Script{{0x01}},
			},
		},
	}
}

// dijkstraGuardPParams returns Dijkstra protocol parameters carrying a
// PlutusV2 cost model, standing in for HardForkBabbage's fabricated default
// that dijkstraSyntheticV2CostModelGuard prunes before checking presence.
func dijkstraGuardPParams() *gdijkstra.DijkstraProtocolParameters {
	return &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra,
			},
			CostModels: map[uint][]int64{
				1: {1, 2, 3},
			},
		},
	}
}

// TestValidateTxDijkstraRejectsPlutusV2WhenSynthetic pins that
// ValidateTxDijkstra delegates phase-2 validation entirely to
// gdijkstra.UtxoValidatePlutusScripts, which has no idea about Dingo's
// synthetic marker: without dijkstraSyntheticV2CostModelGuard, a transaction
// using a synthetic-cost-model PlutusV2 script would reach that delegate and
// be priced against the fabricated value instead of rejected. The skip-phase-2
// case covers the other half: shouldSkipPhase2Validation returns nil before
// ever reaching the delegate, so the guard must run before that shortcut too.
func TestValidateTxDijkstraRejectsPlutusV2WhenSynthetic(t *testing.T) {
	for _, skipPhase2 := range []bool{false, true} {
		name := "normal path"
		if skipPhase2 {
			name = "skip phase 2 path"
		}
		t.Run(name, func(t *testing.T) {
			disablePhase1RulesForTest(t)

			ls := newMockLedgerState()
			ls.syntheticV2CostModel = true
			ls.skipPhase2Validation = skipPhase2

			err := ValidateTxDijkstra(
				dijkstraSyntheticV2Tx(),
				0,
				ls,
				dijkstraGuardPParams(),
			)

			require.ErrorIs(t, err, ErrNoCostModelForPlutusV2)
		})
	}
}

// TestValidateTxDijkstraAllowsNonPlutusV2TxWhenSynthetic proves the guard is
// additive: a transaction that never witnesses a PlutusV2 script is not
// rejected merely because the synthetic marker happens to be set.
func TestValidateTxDijkstraAllowsNonPlutusV2TxWhenSynthetic(t *testing.T) {
	disablePhase1RulesForTest(t)

	ls := newMockLedgerState()
	ls.syntheticV2CostModel = true
	ls.skipPhase2Validation = true

	err := ValidateTxDijkstra(
		&mockConwayFeeTx{},
		0,
		ls,
		dijkstraGuardPParams(),
	)

	require.NoError(t, err)
}

// TestValidateTxDijkstraRejectsPlutusV2WhenSyntheticSubTransaction verifies
// the concrete Dijkstra transaction path, in addition to the mock path used
// by other tests. The earlier Dijkstra tests all used a *mockConwayFeeTx (not
// a concrete *gdijkstra.DijkstraTransaction),
// which takes usedPlutusVersions' plain witness-set-scan fallback rather
// than the dijkstraScriptLevels resolution a real Dijkstra transaction
// actually goes through -- leaving the sub-transaction and reference-script
// resolution paths dijkstraSyntheticV2CostModelGuard's doc comment claims to
// cover unverified. This uses a real concrete transaction with the PlutusV2
// script witnessed and needed only inside a sub-transaction's own spend
// input, empirically confirming dijkstraScriptLevels' per-level Needed
// computation (which dijkstraConwayFeatureTransaction scopes to each level's
// own body/witnesses) folds a sub-transaction's needed languages into the
// top-level usedPlutusVersions result -- the same mechanism
// UtxoValidatePlutusScripts itself already depends on to enforce
// UnsupportedScriptInSubtransactionError, so this guard's coverage cannot
// regress silently if that upstream mechanism ever changed.
func TestValidateTxDijkstraRejectsPlutusV2WhenSyntheticSubTransaction(
	t *testing.T,
) {
	disablePhase1RulesForTest(t)

	plutusV2Script := lcommon.PlutusV2Script([]byte{0x01})
	scriptAddr := newTestScriptAddress(t, plutusV2Script)
	subTxInput := shelley.MustNewShelleyTransactionInput(
		strings.Repeat("ab", 32),
		0,
	)

	ls := newMockLedgerState()
	ls.syntheticV2CostModel = true
	ls.skipPhase2Validation = true
	ls.utxos[subTxInput.Id().String()+"#0"] = lcommon.Utxo{
		Id: subTxInput,
		Output: testAddressOutput{
			testOutput: newTestOutput(1_000_000),
			addr:       scriptAddr,
		},
	}

	tx := &gdijkstra.DijkstraTransaction{
		Body: gdijkstra.DijkstraTransactionBody{
			TxSubTransactions: cbor.NewSetType(
				[]gdijkstra.DijkstraSubTransaction{{
					Body: gdijkstra.DijkstraSubTransactionBody{
						TxInputs: conway.NewConwayTransactionInputSet(
							[]shelley.ShelleyTransactionInput{subTxInput},
						),
					},
					WitnessSet: gdijkstra.DijkstraTransactionWitnessSet{
						WsPlutusV2Scripts: cbor.NewSetType(
							[]lcommon.PlutusV2Script{plutusV2Script},
							false,
						),
						WsRedeemers: gdijkstra.DijkstraRedeemers{
							Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
								{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
									ExUnits: lcommon.ExUnits{
										Steps:  1,
										Memory: 1,
									},
								},
							},
						},
					},
				}},
				false,
			),
		},
		TxIsValid: true,
	}

	err := ValidateTxDijkstra(
		tx,
		0,
		ls,
		dijkstraGuardPParams(),
	)

	require.ErrorIs(t, err, ErrNoCostModelForPlutusV2)
}

// TestValidateTxDijkstraRejectsPlutusV2WhenSyntheticReferenceScript is
// TestValidateTxDijkstraRejectsPlutusV2WhenSyntheticSubTransaction's
// counterpart for the reference-script resolution path: a real concrete
// transaction whose PlutusV2 script is never directly witnessed, only
// resolved from a reference input, and needed by a separate spend input at
// that script's address.
func TestValidateTxDijkstraRejectsPlutusV2WhenSyntheticReferenceScript(
	t *testing.T,
) {
	disablePhase1RulesForTest(t)

	plutusV2Script := lcommon.PlutusV2Script([]byte{0x01})
	scriptAddr := newTestScriptAddress(t, plutusV2Script)
	spendInput := shelley.MustNewShelleyTransactionInput(
		strings.Repeat("cd", 32),
		0,
	)
	refInput := shelley.MustNewShelleyTransactionInput(
		strings.Repeat("ef", 32),
		0,
	)

	ls := newMockLedgerState()
	ls.syntheticV2CostModel = true
	ls.skipPhase2Validation = true
	ls.utxos[spendInput.Id().String()+"#0"] = lcommon.Utxo{
		Id: spendInput,
		Output: testAddressOutput{
			testOutput: newTestOutput(1_000_000),
			addr:       scriptAddr,
		},
	}
	ls.utxos[refInput.Id().String()+"#0"] = lcommon.Utxo{
		Id: refInput,
		Output: testAddressScriptOutput{
			testOutput: newTestOutput(1_000_000),
			addr:       newTestKeyAddress(t),
			scriptRef:  plutusV2Script,
		},
	}

	tx := &gdijkstra.DijkstraTransaction{
		Body: gdijkstra.DijkstraTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{spendInput},
			),
			TxReferenceInputs: cbor.NewSetType(
				[]shelley.ShelleyTransactionInput{refInput},
				false,
			),
		},
		WitnessSet: gdijkstra.DijkstraTransactionWitnessSet{
			WsRedeemers: gdijkstra.DijkstraRedeemers{
				Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
					{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
						ExUnits: lcommon.ExUnits{Steps: 1, Memory: 1},
					},
				},
			},
		},
		TxIsValid: true,
	}

	err := ValidateTxDijkstra(
		tx,
		0,
		ls,
		dijkstraGuardPParams(),
	)

	require.ErrorIs(t, err, ErrNoCostModelForPlutusV2)
}

const (
	refFeeTestStride    = 100
	refFeeTestBase      = 1_000
	refFeeTestBalance   = uint64(50_000_000)
	refFeeTestPerByte   = 1
	refFeeTestMultNum   = 2
	refFeeTestMultDenom = 1
)

// tieredRefScriptFee prices each full stride at perByte * multiplier^tier per
// byte and the remainder at the next tier, rounded down. It is written out
// here so the expectation does not come from the fee code under test.
func tieredRefScriptFee(size uint64) uint64 {
	price := big.NewRat(refFeeTestPerByte, 1)
	mult := big.NewRat(refFeeTestMultNum, refFeeTestMultDenom)
	total := new(big.Rat)
	remaining := size
	for remaining >= refFeeTestStride {
		total.Add(
			total,
			new(big.Rat).Mul(price, big.NewRat(refFeeTestStride, 1)),
		)
		price.Mul(price, mult)
		remaining -= refFeeTestStride
	}
	total.Add(total, new(big.Rat).Mul(price, new(big.Rat).SetUint64(remaining)))
	return new(big.Int).Quo(total.Num(), total.Denom()).Uint64()
}

func refFeeTestParams() *gdijkstra.DijkstraProtocolParameters {
	return &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			MinFeeB:      refFeeTestBase,
			MaxTxSize:    16_384,
			MaxValueSize: 5_000,
			MinFeeRefScriptCostPerByte: &cbor.Rat{
				Rat: big.NewRat(refFeeTestPerByte, 1),
			},
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra,
			},
		},
		MaxRefScriptSizePerTx:    100_000,
		MaxRefScriptSizePerBlock: 1_000_000,
		RefScriptCostStride:      refFeeTestStride,
		RefScriptCostMultiplier: &cbor.Rat{
			Rat: big.NewRat(refFeeTestMultNum, refFeeTestMultDenom),
		},
	}
}

func refFeeTestScriptOutput(
	t *testing.T,
	scriptSize int,
) referenceOverlapScriptOutput {
	t.Helper()
	return referenceOverlapScriptOutput{
		testAddressScriptOutput: testAddressScriptOutput{
			testOutput: newTestOutput(2_000_000),
			addr:       newTestKeyAddress(t),
			scriptRef:  lcommon.PlutusV4Script(make([]byte, scriptSize)),
		},
	}
}

func refFeeTestOutput(
	t *testing.T,
	amount uint64,
) gdijkstra.DijkstraTransactionOutput {
	t.Helper()
	return gdijkstra.DijkstraTransactionOutput{
		Output: babbage.BabbageTransactionOutput{
			OutputAddress: newTestKeyAddress(t),
			OutputAmount:  mary.MaryTransactionOutputValue{Amount: amount},
		},
	}
}

var (
	refFeeTestInput = shelley.MustNewShelleyTransactionInput(
		"a228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee11", 0,
	)
	refFeeTestRefInput = shelley.MustNewShelleyTransactionInput(
		"b228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee22", 0,
	)
	refFeeTestChildInput = shelley.MustNewShelleyTransactionInput(
		"c228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee33", 0,
	)
)

// newRefFeeTestTx builds a transaction paying fee. The reference script sits
// on a top-level reference input, or on a sub-transaction reference input when
// inChild is set.
func newRefFeeTestTx(
	t *testing.T,
	fee uint64,
	inChild bool,
) *gdijkstra.DijkstraTransaction {
	t.Helper()
	body := gdijkstra.DijkstraTransactionBody{
		TxInputs: conway.NewConwayTransactionInputSet(
			[]shelley.ShelleyTransactionInput{refFeeTestInput},
		),
		TxOutputs: []gdijkstra.DijkstraTransactionOutput{
			refFeeTestOutput(t, refFeeTestBalance-fee),
		},
		TxFee: fee,
	}
	refSet := cbor.NewSetType(
		[]shelley.ShelleyTransactionInput{refFeeTestRefInput},
		false,
	)
	if inChild {
		body.TxSubTransactions = cbor.NewSetType(
			[]gdijkstra.DijkstraSubTransaction{{
				Body: gdijkstra.DijkstraSubTransactionBody{
					TxInputs: conway.NewConwayTransactionInputSet(
						[]shelley.ShelleyTransactionInput{refFeeTestChildInput},
					),
					TxOutputs: []gdijkstra.DijkstraTransactionOutput{
						refFeeTestOutput(t, 1_000_000),
					},
					TxReferenceInputs: refSet,
				},
			}},
			false,
		)
	} else {
		body.TxReferenceInputs = refSet
	}
	return &gdijkstra.DijkstraTransaction{Body: body, TxIsValid: true}
}

func newRefFeeTestState(t *testing.T, scriptSize int) *mockLedgerState {
	t.Helper()
	state := newMockLedgerState()
	state.networkId = uint(lcommon.AddressNetworkTestnet)
	state.addUtxo(refFeeTestInput, newTestOutput(refFeeTestBalance))
	state.addUtxo(refFeeTestChildInput, newTestOutput(1_000_000))
	state.addUtxo(refFeeTestRefInput, refFeeTestScriptOutput(t, scriptSize))
	return state
}

func requireFeeTooSmall(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var feeErr shelley.FeeTooSmallUtxoError
	require.ErrorAs(t, err, &feeErr)
}

func TestValidateTxDijkstraTieredRefScriptFeeBoundaries(t *testing.T) {
	t.Parallel()
	sizes := []int{0, 99, 100, 101, 199, 200, 250, 300}
	for _, size := range sizes {
		t.Run(big.NewInt(int64(size)).String(), func(t *testing.T) {
			t.Parallel()
			minFee := uint64(refFeeTestBase) + tieredRefScriptFee(uint64(size))
			state := newRefFeeTestState(t, size)
			params := refFeeTestParams()

			err := ValidateTxDijkstra(
				newRefFeeTestTx(t, minFee, false), 0, state, params,
			)
			require.NoError(
				t,
				err,
				"exactly paid fee %d must be accepted",
				minFee,
			)

			err = ValidateTxDijkstra(
				newRefFeeTestTx(t, minFee-1, false), 0, state, params,
			)
			requireFeeTooSmall(t, err)
		})
	}
}

func TestValidateTxDijkstraChildRefScriptsIncludedInFee(t *testing.T) {
	t.Parallel()
	const size = 250
	state := newRefFeeTestState(t, size)
	minFee := uint64(refFeeTestBase) + tieredRefScriptFee(size)

	// The script sits on a sub-transaction reference input; the minimum fee
	// charges it like a top-level reference script.
	err := ValidateTxDijkstra(
		newRefFeeTestTx(t, minFee, true), 0, state, refFeeTestParams(),
	)
	require.NoError(t, err)

	err = ValidateTxDijkstra(
		newRefFeeTestTx(t, minFee-1, true), 0, state, refFeeTestParams(),
	)
	requireFeeTooSmall(t, err)
}

func TestDijkstraEvaluationFeeChargesChildRefScripts(t *testing.T) {
	t.Parallel()
	const size = 250
	state := newRefFeeTestState(t, size)
	params := refFeeTestParams()
	var exUnits lcommon.ExUnits
	topTx := newRefFeeTestTx(t, refFeeTestBase, false)
	childTx := newRefFeeTestTx(t, refFeeTestBase, true)

	topFee, err := dijkstraEvaluationFee(
		topTx, TxSizeForFee(topTx), state, params, exUnits,
	)
	require.NoError(t, err)
	childFee, err := dijkstraEvaluationFee(
		childTx, TxSizeForFee(childTx), state, params, exUnits,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		topFee,
		childFee,
		"sub-transaction reference scripts must be charged like top-level ones",
	)
	require.GreaterOrEqual(t, childFee, tieredRefScriptFee(size))
}

func TestValidateTxDijkstraRefScriptFeeWithEmptyGenesisUpgrade(t *testing.T) {
	t.Parallel()
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(
		t,
		cfg.LoadDijkstraGenesisFromReader(strings.NewReader("{}")),
	)
	prev := refFeeTestParams().ConwayProtocolParameters
	prev.ProtocolVersion.Major = gdijkstra.MinProtocolVersionDijkstra - 1
	upgraded, err := HardForkDijkstra(cfg, &prev)
	require.NoError(t, err)

	// 30000 bytes: one full 25600-byte tier at 1/byte plus 4400 bytes at 1.2.
	const size = 30_000
	const refFee = 25_600 + 5_280
	minFee := uint64(refFeeTestBase + refFee)
	state := newRefFeeTestState(t, size)

	require.NoError(
		t,
		ValidateTxDijkstra(
			newRefFeeTestTx(t, minFee, false), 0, state, upgraded,
		),
	)
	requireFeeTooSmall(
		t,
		ValidateTxDijkstra(
			newRefFeeTestTx(t, minFee-1, false), 0, state, upgraded,
		),
	)
}

func TestRefScriptFeeUsesGenesisStrideAndMultiplier(t *testing.T) {
	t.Parallel()
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(t, cfg.LoadDijkstraGenesisFromReader(strings.NewReader(
		`{"refScriptCostStride": 100, "refScriptCostMultiplier": 2}`,
	)))
	prev := refFeeTestParams().ConwayProtocolParameters
	prev.ProtocolVersion.Major = gdijkstra.MinProtocolVersionDijkstra - 1
	upgraded, err := HardForkDijkstra(cfg, &prev)
	require.NoError(t, err)
	params, ok := upgraded.(*gdijkstra.DijkstraProtocolParameters)
	require.True(t, ok)

	// 250 bytes at the genesis stride and multiplier: 100 at 1, 100 at 2 and
	// 50 at 4. The Conway stride would price them at one flat tier of 250.
	const size = 250
	const refFee = 100 + 200 + 200
	require.Equal(t, uint64(refFee), tieredRefScriptFee(size))
	minFee := uint64(refFeeTestBase + refFee)
	state := newRefFeeTestState(t, size)

	require.NoError(t, ValidateTxDijkstra(
		newRefFeeTestTx(t, minFee, false), 0, state, upgraded,
	))
	requireFeeTooSmall(t, ValidateTxDijkstra(
		newRefFeeTestTx(t, minFee-1, false), 0, state, upgraded,
	))

	fee, _, _, err := EvaluateTxDijkstra(
		newRefFeeTestTx(t, minFee, false), state, params,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		CalculateMinFee(
			TxSizeForFee(newRefFeeTestTx(t, minFee, false)),
			lcommon.ExUnits{},
			params.MinFeeA,
			params.MinFeeB,
			nil,
			nil,
		)+refFee,
		fee,
	)
}

// TestEvaluateTxDijkstraFeeUsesProtocolRefScriptTiers pins the evaluation fee
// to the Dijkstra minimum-fee rule, which prices reference scripts at the
// protocol stride and multiplier rather than the fixed Conway tiers.
func TestEvaluateTxDijkstraFeeUsesProtocolRefScriptTiers(t *testing.T) {
	t.Parallel()
	spendIn := shelley.MustNewShelleyTransactionInput(
		"a228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee11", 0,
	)
	refIn := shelley.MustNewShelleyTransactionInput(
		"b228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee22", 0,
	)
	ls := newMockLedgerState()
	ls.addUtxo(spendIn, babbage.BabbageTransactionOutput{
		OutputAmount: mary.MaryTransactionOutputValue{Amount: 10_000_000},
	})
	ls.addUtxo(refIn, babbage.BabbageTransactionOutput{
		OutputAmount: mary.MaryTransactionOutputValue{Amount: 2_000_000},
		TxOutScriptRef: &lcommon.ScriptRef{
			Type:   lcommon.ScriptRefTypePlutusV4,
			Script: lcommon.PlutusV4Script(make([]byte, 250)),
		},
	})
	tx := &gdijkstra.DijkstraTransaction{
		Body: gdijkstra.DijkstraTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{spendIn},
			),
			TxReferenceInputs: cbor.NewSetType(
				[]shelley.ShelleyTransactionInput{refIn},
				false,
			),
		},
		TxIsValid: true,
	}
	pp := &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			MinFeeB:                    1_000,
			MinFeeRefScriptCostPerByte: &cbor.Rat{Rat: big.NewRat(1, 1)},
		},
		RefScriptCostStride:     100,
		RefScriptCostMultiplier: &cbor.Rat{Rat: big.NewRat(2, 1)},
	}

	fee, _, _, err := EvaluateTxDijkstra(tx, ls, pp)
	require.NoError(t, err)
	// 100 bytes at 1, 100 at 2 and 50 at 4; the Conway tiers would charge 250.
	require.Equal(t, uint64(1_000+100+200+200), fee)
	ledgerMin, err := gdijkstra.MinFeeTxWithUtxo(tx, pp, ls)
	require.NoError(t, err)
	require.Equal(t, ledgerMin, fee)
	pp.RefScriptCostStride = 0
	pp.RefScriptCostMultiplier = nil
	fee, _, _, err = EvaluateTxDijkstra(tx, ls, pp)
	require.NoError(t, err)
	require.Equal(t, uint64(1_000+250), fee,
		"absent Dijkstra tiers retain Conway reference-script pricing")
}

// requireDijkstraPlutusFailureReconstruction checks that a top-level
// Dijkstra script failure carries the cardano-ledger PlutusWithContext
// reconstruction the node-to-client rejection reports: base64 CBOR of
// [protocol major, [language, script], args, ex units, cost model].
func requireDijkstraPlutusFailureReconstruction(t *testing.T, err error) {
	t.Helper()
	var level gdijkstra.PlutusScriptLevelFailedError
	require.ErrorAs(t, err, &level)
	require.Nil(t, level.SubTransactionIndex)
	reconstructor, ok := errors.AsType[*lcommon.PlutusEvaluationError](err)
	require.True(t, ok, "script failure %T carries no reconstruction", err)
	require.NotNil(t, reconstructor)
	encoded, err := reconstructor.PlutusFailureReconstruction()
	require.NoError(t, err)
	raw, err := base64.StdEncoding.DecodeString(string(encoded))
	require.NoError(t, err)
	var reconstruction struct {
		_             struct{} `cbor:",toarray"`
		ProtocolMajor uint
		Script        struct {
			_        struct{} `cbor:",toarray"`
			Language uint
			Bytes    []byte
		}
		Args      cbor.RawMessage
		ExUnits   []uint64
		CostModel []int64
	}
	_, err = cbor.Decode(raw, &reconstruction)
	require.NoError(t, err)
	require.Equal(t, uint(gdijkstra.MinProtocolVersionDijkstra), reconstruction.ProtocolMajor)
	require.Equal(t, uint(3), reconstruction.Script.Language, "PlutusV4")
	require.Equal(t, []byte{0x41, 0x00}, reconstruction.Script.Bytes)
	require.Equal(t, []uint64{10_000_000, 10_000_000}, reconstruction.ExUnits)
	require.NotEmpty(t, reconstruction.CostModel)
	require.NotEmpty(t, reconstruction.Args)
}
