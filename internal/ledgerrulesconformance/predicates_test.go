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

package ledgerrulesconformance

import (
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
)

func TestRulePredicatesNameTypedLedgerFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"transaction size", shelley.MaxTxSizeUtxoError{TxSize: 201, MaxTxSize: 100}, "MaxTxSizeUTxO"},
		{"execution units", alonzo.ExUnitsTooBigUtxoError{}, "ExUnitsTooBigUTxO"},
		{"proposal procedures in V1", conway.ProposalProceduresWithPlutusV1V2Error{PlutusVersion: "PlutusV1"}, "ProposalProceduresFieldNotSupported"},
		{"treasury donation in V1", conway.TreasuryDonationWithPlutusV1V2Error{PlutusVersion: "PlutusV1"}, "TreasuryDonationFieldNotSupported"},
		{"voting procedures in V1", conway.VotingProceduresWithPlutusV1V2Error{PlutusVersion: "PlutusV1"}, "VotingProceduresFieldNotSupported"},
		{"current treasury in V1", conway.CurrentTreasuryValueWithPlutusV1V2Error{PlutusVersion: "PlutusV1"}, "CurrentTreasuryFieldNotSupported"},
		{"inline datums in V1", common.InlineDatumsNotSupportedError{PlutusVersion: "PlutusV1"}, "InlineDatumsNotSupported"},
		{"script data hash mismatch", common.ScriptDataHashMismatchError{}, "PPViewHashesDontMatch"},
		{"missing script data hash", common.MissingScriptDataHashError{}, "PPViewHashesDontMatch"},
		{"extraneous script data hash", common.ExtraneousScriptDataHashError{}, "PPViewHashesDontMatch"},
		{"missing redeemer", common.MissingRedeemerForScriptError{}, "MissingRedeemers"},
		{"extra redeemer", common.ExtraRedeemerError{}, "ExtraRedeemers"},
		{"extraneous redeemer", common.ExtraneousRedeemerError{}, "ExtraRedeemers"},
		{"supplemental datums", common.NotAllowedSupplementalDatumsError{}, "NotAllowedSupplementalDatums"},
		{"native script", conway.NativeScriptFailedError{}, "ScriptWitnessNotValidatingUTXOW"},
		{"cost model", common.MissingCostModelError{Version: 0}, "MissingCostModel"},
		{"empty parameter update", conway.ProtocolParameterUpdateEmptyError{}, "MalformedProposal"},
		{"zero parameter", conway.ProtocolParameterUpdateFieldZeroError{FieldName: "maxTxSize"}, "MalformedProposal"},
		{"malformed action", conway.MalformedGovActionError{Reason: "x"}, "MalformedProposal"},
		{"committee expiry", conway.CommitteeMemberAlreadyExpiredError{ExpiryEpoch: 1, CurrentEpoch: 9}, "ExpirationEpochTooSmall"},
		{"committee conflict", conway.ConflictingCommitteeUpdateError{}, "ConflictingCommitteeUpdate"},
		{"proposal deposit", conway.ProposalDepositIncorrectError{Supplied: 122, Expected: 123}, "ProposalDepositIncorrect"},
		{"pool metadata hash", shelley.PoolMetadataHashTooBigError{Supplied: 33, Max: 32}, "PoolMetadataHashTooBig"},
		{
			"DRep refund",
			conway.CertificateRefundIncorrectError{
				CertificateType: common.CertificateTypeDeregistrationDrep,
			},
			"IncorrectDepositDRep",
		},
		{
			"stake refund",
			conway.CertificateRefundIncorrectError{
				CertificateType: common.CertificateTypeDeregistration,
			},
			"IncorrectDepositDELEG",
		},
	} {
		for _, wrapped := range []struct {
			name string
			err  error
		}{
			{"bare", tc.err},
			{"wrapped", fmt.Errorf("conway utxo validation rule 1: %w", tc.err)},
			{"joined", errors.Join(errors.New("another rule"), tc.err)},
		} {
			t.Run(tc.name+"/"+wrapped.name, func(t *testing.T) {
				t.Parallel()
				got := rulePredicates(
					&conway.ConwayTransaction{},
					mockledger.NewLedgerStateBuilder().Build(),
					wrapped.err,
				)
				if !slices.Contains(got, tc.want) {
					t.Fatalf(
						"rulePredicates(%v) = %v, want %s",
						wrapped.err,
						got,
						tc.want,
					)
				}
			})
		}
	}
}

func TestRulePredicatesIgnoreOtherFailures(t *testing.T) {
	t.Parallel()
	got := rulePredicates(
		&conway.ConwayTransaction{},
		mockledger.NewLedgerStateBuilder().Build(),
		errors.Join(
			errors.New("another rule"),
			conway.DRepNotRegisteredError{},
		),
	)
	if len(got) != 0 {
		t.Fatalf("rulePredicates named %v for a failure it does not map", got)
	}
}

func TestMissingDatumPredicateSeparatesTheTwoRules(t *testing.T) {
	t.Parallel()
	const (
		withHash = "a300581d70fc61e623d413aa67dc9367e8e48f5ab7f38093e871af6d9dd27b717e011a004c4b40028200582003170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314"
		noDatum  = "a200581d6093c191b1094746961f6f00fba27f3d8eff6a66490baf806d4e179fd8011a002dc6c0"
	)
	hashedInput, hashedUtxo := fixtureReferenceScriptInput(t, 0x01, 1)
	bareInput, bareUtxo := fixtureReferenceScriptInput(t, 0x02, 1)
	hashedUtxo.Output = mustOutput(t, withHash)
	bareUtxo.Output = mustOutput(t, noDatum)
	state := fixtureReferenceScriptState(hashedUtxo, bareUtxo)
	for _, tc := range []struct {
		name  string
		input common.TransactionInput
		want  string
	}{
		{"datum hash without witness datum", hashedInput, "MissingRequiredDatums"},
		{"no datum at all", bareInput, "UnspendableUTxONoDatumHash"},
		{"unresolvable input", shelleyInput(t, 0x09), "MissingRequiredDatums"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := rulePredicates(
				&conway.ConwayTransaction{},
				state,
				common.MissingDatumForSpendingScriptError{Input: tc.input},
			)
			if !slices.Equal(got, []string{tc.want}) {
				t.Fatalf("rulePredicates = %v, want [%s]", got, tc.want)
			}
		})
	}
}

func TestProposalNetworkPredicatesSeparateReturnAndWithdrawalAccounts(
	t *testing.T,
) {
	t.Parallel()
	const ledgerNetwork = 0
	account := func(network uint8) common.Address {
		addr, err := common.NewAddressFromParts(
			common.AddressTypeNoneKey,
			network,
			nil,
			make([]byte, common.Blake2b224Size),
		)
		if err != nil {
			t.Fatal(err)
		}
		return addr
	}
	for _, tc := range []struct {
		name           string
		returnNetwork  uint8
		withdrawalNet  uint8
		wantReturn     bool
		wantWithdrawal bool
	}{
		{"return account only", 1, 0, true, false},
		{"withdrawal account only", 0, 1, false, true},
		{"both", 1, 1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			withdrawal := account(tc.withdrawalNet)
			tx := &conway.ConwayTransaction{}
			tx.Body.TxProposalProcedures = []conway.ConwayProposalProcedure{{
				PPRewardAccount: account(tc.returnNetwork),
				PPGovAction: conway.ConwayGovAction{
					Type: uint(common.GovActionTypeTreasuryWithdrawal),
					Action: &common.TreasuryWithdrawalGovAction{
						Withdrawals: map[*common.Address]uint64{&withdrawal: 1},
					},
				},
			}}
			got := rulePredicates(
				tx,
				mockledger.NewLedgerStateBuilder().Build(),
				conway.WrongNetworkProposalAddressError{NetId: ledgerNetwork},
			)
			if slices.Contains(
				got,
				"ProposalProcedureNetworkIdMismatch",
			) != tc.wantReturn ||
				slices.Contains(
					got,
					"TreasuryWithdrawalsNetworkIdMismatch",
				) != tc.wantWithdrawal {
				t.Fatalf(
					"rulePredicates = %v, want return=%t withdrawal=%t",
					got, tc.wantReturn, tc.wantWithdrawal,
				)
			}
		})
	}
}

func TestUntypedLedgerFailuresMapByMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		predicate string
		message   string
	}{
		{
			"ByronTxOutInContext",
			"conway plutus validation: failed to construct script context: cannot represent a Byron TxOut in Plutus context",
		},
		{
			"InvalidMetadata",
			"conway utxo validation rule 2: malformed auxiliary-data Plutus V1 script c222: decode Plutus program: invalid term tag: 15",
		},
		{
			"ReferenceInputsNotDisjointFromInputs",
			"conway plutus validation: failed to construct script context: plutus V3 reference input 7ab4#0 is also a regular input",
		},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			t.Parallel()
			err := errors.New(tc.message)
			if !predicateMatches(err, expectedDoc{Predicate: tc.predicate}) {
				t.Fatalf("%q did not match %s", tc.message, tc.predicate)
			}
			got, ok := observedLedgerResult("rejected: " + tc.message)
			if !ok || got != tc.predicate {
				t.Fatalf(
					"observedLedgerResult = %q, %v; want %s",
					got,
					ok,
					tc.predicate,
				)
			}
		})
	}
}

func shelleyInput(t *testing.T, hashByte byte) common.TransactionInput {
	t.Helper()
	input, _ := fixtureReferenceScriptInput(t, hashByte, 1)
	return input
}

func mustOutput(t *testing.T, cborHex string) common.TransactionOutput {
	t.Helper()
	data, err := hex.DecodeString(cborHex)
	if err != nil {
		t.Fatal(err)
	}
	output, err := babbage.NewBabbageTransactionOutputFromCbor(data)
	if err != nil {
		t.Fatal(err)
	}
	return output
}

// A delegation failure names its own predicate, but the ledger reports other
// failures beside it, and the report scores any one of them that NDC expects.
func TestScoreRejectionMatchesExpectedBesideDelegationFailure(t *testing.T) {
	t.Parallel()
	credential := common.Credential{CredType: common.CredentialTypeAddrKeyHash}
	tx := &conway.ConwayTransaction{}
	tx.Body.TxCertificates = append(
		tx.Body.TxCertificates,
		common.CertificateWrapper{
			Certificate: &common.VoteDelegationCertificate{
				StakeCredential: credential,
			},
		},
	)
	state := mockledger.NewLedgerStateBuilder().Build()
	validationErr := errors.Join(
		conway.DelegateUnregisteredStakeCredentialError{Credential: credential},
		shelley.MaxTxSizeUtxoError{},
	)
	for _, want := range []string{
		"MaxTxSizeUTxO",
		"StakeCredentialInvalidVoteDelegation",
	} {
		outcome, failure, err := scoreRejection(
			"case",
			expectedDoc{Predicate: want},
			tx,
			state,
			validationErr,
		)
		if err != nil || failure != nil || outcome.Result != want {
			t.Fatalf(
				"expected %s: outcome %+v, failure %+v, err %v",
				want,
				outcome,
				failure,
				err,
			)
		}
	}
}

func TestDepositFailuresAreScoredByCertificateType(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		certType common.CertificateType
		want     string
		other    string
	}{
		{
			"stake registration",
			common.CertificateTypeStakeRegistration,
			"IncorrectDepositDELEG",
			"IncorrectDepositDRep",
		},
		{
			"conway stake registration",
			common.CertificateTypeRegistration,
			"IncorrectDepositDELEG",
			"IncorrectDepositDRep",
		},
		{
			"DRep registration",
			common.CertificateTypeRegistrationDrep,
			"IncorrectDepositDRep",
			"IncorrectDepositDELEG",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := fmt.Errorf("conway utxo validation rule 1: %w",
				conway.CertificateDepositIncorrectError{
					CertificateType: tc.certType,
					Supplied:        1,
					Expected:        2,
				})
			tx := &conway.ConwayTransaction{}
			state := mockledger.NewLedgerStateBuilder().Build()
			if got := rulePredicates(tx, state, err); !slices.Equal(
				got,
				[]string{tc.want},
			) {
				t.Fatalf("rulePredicates = %v, want [%s]", got, tc.want)
			}
			outcome, failure, scoreErr := scoreRejection(
				"case",
				expectedDoc{Predicate: tc.want},
				tx,
				state,
				err,
			)
			if scoreErr != nil || failure != nil || outcome.Result != tc.want {
				t.Fatalf(
					"expected %s: outcome %q, failure %v, err %v",
					tc.want, outcome.Result, failure, scoreErr,
				)
			}
			outcome, failure, scoreErr = scoreRejection(
				"case",
				expectedDoc{Predicate: tc.other},
				tx,
				state,
				err,
			)
			if scoreErr != nil || failure == nil || outcome.Result != tc.want {
				t.Fatalf(
					"expected %s: outcome %q, failure %v, err %v; want a failure reporting %s",
					tc.other, outcome.Result, failure, scoreErr, tc.want,
				)
			}
		})
	}
}

func TestDepositPredicatesCoverEveryFailure(t *testing.T) {
	t.Parallel()
	err := errors.Join(
		conway.CertificateDepositIncorrectError{
			CertificateType: common.CertificateTypeStakeRegistration,
		},
		fmt.Errorf("wrapped: %w", conway.CertificateDepositIncorrectError{
			CertificateType: common.CertificateTypeRegistrationDrep,
		}),
		conway.CertificateRefundIncorrectError{
			CertificateType: common.CertificateTypeDeregistrationDrep,
		},
	)
	want := []string{
		"IncorrectDepositDELEG",
		"IncorrectDepositDRep",
		"IncorrectDepositDRep",
	}
	if got := depositPredicates(err); !slices.Equal(got, want) {
		t.Fatalf("depositPredicates = %v, want %v", got, want)
	}
	state := mockledger.NewLedgerStateBuilder().Build()
	got := rulePredicates(&conway.ConwayTransaction{}, state, err)
	for _, predicate := range []string{"IncorrectDepositDELEG", "IncorrectDepositDRep"} {
		if !slices.Contains(got, predicate) {
			t.Fatalf("rulePredicates = %v, want %s", got, predicate)
		}
	}
}

func TestRefundMismatchReportsCertificateTypePredicate(t *testing.T) {
	t.Parallel()
	err := conway.CertificateRefundIncorrectError{
		CertificateType: common.CertificateTypeDeregistrationDrep,
	}
	outcome, failure, scoreErr := scoreRejection(
		"case",
		expectedDoc{Predicate: "IncorrectDepositDELEG"},
		&conway.ConwayTransaction{},
		mockledger.NewLedgerStateBuilder().Build(),
		err,
	)
	if scoreErr != nil || failure == nil ||
		outcome.Result != "IncorrectDepositDRep" {
		t.Fatalf(
			"outcome %q, failure %v, err %v; want a failure reporting IncorrectDepositDRep",
			outcome.Result, failure, scoreErr,
		)
	}
}
