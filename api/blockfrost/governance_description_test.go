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

package blockfrost

import (
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// Each action renders as cardano-ledger's JSON, which db-sync stores and
// Blockfrost serves. The values and the expected JSON are the Preview
// fixtures' (governance-proposal-*-detail), except the 0.66 quorum, which
// is preprod's.
func TestGovernanceDescriptionIsLedgerJSON(t *testing.T) {
	t.Parallel()
	actionID := func(txHex string) *lcommon.GovActionId {
		var id lcommon.GovActionId
		copy(id.TransactionId[:], mustHex(txHex))
		return &id
	}
	keyCredential := func(hashHex string) *lcommon.Credential {
		var c lcommon.Credential
		copy(c.Credential[:], mustHex(hashHex))
		return &c
	}
	const policy = "fa24fb305126805cf2164c161d852a0e7330cf988f1fe558cf7d4a64"
	nOpt := uint(600)
	utxoCost := uint64(3000)
	account, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, 0, nil,
		mustHex("4e641f833be7026d9948ff6ab61791123166a1c84f58fd472a6b33a5"),
	)
	require.NoError(t, err)
	var anchorHash [32]byte
	copy(anchorHash[:], mustHex("10cab0c13daf5dee5ed91e5166c5c0f9c02aba55054c77767868f18d1465a6fd"))

	for name, tc := range map[string]struct {
		action lcommon.GovAction
		want   string
	}{
		"parameter change": {
			action: &conway.ConwayParameterChangeGovAction{
				ActionId:    actionID("1f47f3cf2e4f9109be2efe9182cae08307e5778bdfea2150e6903c48edca0b8f"),
				ParamUpdate: conway.ConwayProtocolParameterUpdate{NOpt: &nOpt},
				PolicyHash:  mustHex(policy),
			},
			want: `{"tag":"ParameterChange","contents":[{"txId":"1f47f3cf2e4f9109be2efe9182cae08307e5778bdfea2150e6903c48edca0b8f","govActionIx":0},{"stakePoolTargetNum":600},"` + policy + `"]}`,
		},
		"treasury withdrawals": {
			action: &lcommon.TreasuryWithdrawalGovAction{
				Withdrawals: map[*lcommon.Address]uint64{&account: 283},
				PolicyHash:  mustHex(policy),
			},
			want: `{"tag":"TreasuryWithdrawals","contents":[[[{"network":"Testnet","credential":{"keyHash":"4e641f833be7026d9948ff6ab61791123166a1c84f58fd472a6b33a5"}},283]],"` + policy + `"]}`,
		},
		"new constitution": {
			action: &lcommon.NewConstitutionGovAction{
				Constitution: struct {
					cbor.StructAsArray
					Anchor     lcommon.GovAnchor
					ScriptHash []byte
				}{
					Anchor: lcommon.GovAnchor{
						Url:      "https://metadata.drep.id/data/10cab0c13daf5dee5ed91e5166c5c0f9c02aba55054c77767868f18d1465a6fd",
						DataHash: anchorHash,
					},
					ScriptHash: mustHex("db1bc3c3f99ce68977ceaf27ab4dd917123ef9e73f85c304236eab23"),
				},
			},
			want: `{"tag":"NewConstitution","contents":[null,{"anchor":{"url":"https://metadata.drep.id/data/10cab0c13daf5dee5ed91e5166c5c0f9c02aba55054c77767868f18d1465a6fd","dataHash":"10cab0c13daf5dee5ed91e5166c5c0f9c02aba55054c77767868f18d1465a6fd"},"script":"db1bc3c3f99ce68977ceaf27ab4dd917123ef9e73f85c304236eab23"}]}`,
		},
		"update committee": {
			action: &lcommon.UpdateCommitteeGovAction{
				Credentials: []lcommon.Credential{},
				CredEpochs: map[*lcommon.Credential]uint64{
					keyCredential("19c5d6b49d6c4dc8bd97cb6b47a68e3a7934703c1e62809e6930c477"): 5662,
					keyCredential("6ebf3e3ea7bc4c9ec6e57d52ad405bb62afd3402dd6dbc73ead56023"): 8066,
				},
				Quorum: cbor.Rat{Rat: big.NewRat(7, 19)},
			},
			want: `{"tag":"UpdateCommittee","contents":[null,[],{"keyHash-19c5d6b49d6c4dc8bd97cb6b47a68e3a7934703c1e62809e6930c477":5662,"keyHash-6ebf3e3ea7bc4c9ec6e57d52ad405bb62afd3402dd6dbc73ead56023":8066},{"numerator":7,"denominator":19}]}`,
		},
		"update committee, decimal quorum": {
			action: &lcommon.UpdateCommitteeGovAction{
				Credentials: []lcommon.Credential{},
				CredEpochs: map[*lcommon.Credential]uint64{
					keyCredential("379569411996ae5b16fc5d79ec08cd9cbe420e7a73456c8dc6c13367"): 200,
				},
				Quorum: cbor.Rat{Rat: big.NewRat(66, 100)},
			},
			want: `{"tag":"UpdateCommittee","contents":[null,[],{"keyHash-379569411996ae5b16fc5d79ec08cd9cbe420e7a73456c8dc6c13367":200},0.66]}`,
		},
		"hard fork initiation": {
			action: &lcommon.HardForkInitiationGovAction{
				ActionId: actionID("049ae5d612b2fa825655809133b023d60c7f8cac683c278cf95de1622e4592f3"),
				ProtocolVersion: struct {
					cbor.StructAsArray
					Major uint
					Minor uint
				}{Major: 11},
			},
			want: `{"tag":"HardForkInitiation","contents":[{"txId":"049ae5d612b2fa825655809133b023d60c7f8cac683c278cf95de1622e4592f3","govActionIx":0},{"major":11,"minor":0}]}`,
		},
		"treasury withdrawals in ledger order": {
			action: &lcommon.TreasuryWithdrawalGovAction{
				Withdrawals: map[*lcommon.Address]uint64{
					stakeAccount(t, "stake_test1urmrzdcvepug9067zj4hy56v4un9t59z559f4z3cyzak7js3z5t2t"): 3000,
					stakeAccount(t, "stake_test1upugeuz3jdy0a7hncusutadavzcetdzylgxcldz39hp9n0s0xy0n5"): 2000,
					stakeAccount(t, "stake_test1uzapf83wydusjln97rqr7fen6vgrz5087yqdxm0akqdqkgstjz8g4"): 1000,
				},
			},
			want: `{"tag":"TreasuryWithdrawals","contents":[[` +
				`[{"network":"Testnet","credential":{"keyHash":"788cf0519348fefaf3c721c5f5bd60b195b444fa0d8fb4512dc259be"}},2000],` +
				`[{"network":"Testnet","credential":{"keyHash":"ba149e2e2379097e65f0c03f2733d3103151e7f100d36dfdb01a0b22"}},1000],` +
				`[{"network":"Testnet","credential":{"keyHash":"f631370cc87882bf5e14ab72534caf2655d0a2a50a9a8a3820bb6f4a"}},3000]` +
				`],null]}`,
		},
		"new constitution without a script": {
			action: &lcommon.NewConstitutionGovAction{
				Constitution: struct {
					cbor.StructAsArray
					Anchor     lcommon.GovAnchor
					ScriptHash []byte
				}{
					Anchor: lcommon.GovAnchor{
						Url:      "https://example.com/constitution.txt",
						DataHash: anchorHash,
					},
				},
			},
			want: `{"tag":"NewConstitution","contents":[null,{"anchor":{"url":"https://example.com/constitution.txt","dataHash":"10cab0c13daf5dee5ed91e5166c5c0f9c02aba55054c77767868f18d1465a6fd"}}]}`,
		},
		"parameter change of the UTxO cost": {
			action: &conway.ConwayParameterChangeGovAction{
				ParamUpdate: conway.ConwayProtocolParameterUpdate{AdaPerUtxoByte: &utxoCost},
			},
			want: `{"tag":"ParameterChange","contents":[null,{"utxoCostPerByte":3000},null]}`,
		},
		"quorum at 19 decimal places": {
			action: &lcommon.UpdateCommitteeGovAction{
				Credentials: []lcommon.Credential{},
				CredEpochs:  map[*lcommon.Credential]uint64{},
				Quorum:      cbor.Rat{Rat: big.NewRat(1, 524288)},
			},
			want: `{"tag":"UpdateCommittee","contents":[null,[],{},{"numerator":1,"denominator":524288}]}`,
		},
		"quorum at 18 decimal places": {
			action: &lcommon.UpdateCommitteeGovAction{
				Credentials: []lcommon.Credential{},
				CredEpochs:  map[*lcommon.Credential]uint64{},
				Quorum:      cbor.Rat{Rat: big.NewRat(1, 262144)},
			},
			want: `{"tag":"UpdateCommittee","contents":[null,[],{},0.000003814697265625]}`,
		},
		"quorum past 19 decimal places": {
			action: &lcommon.UpdateCommitteeGovAction{
				Credentials: []lcommon.Credential{},
				CredEpochs:  map[*lcommon.Credential]uint64{},
				Quorum:      cbor.Rat{Rat: big.NewRat(1, 1048576)},
			},
			want: `{"tag":"UpdateCommittee","contents":[null,[],{},{"numerator":1,"denominator":1048576}]}`,
		},
		"info action": {
			action: &lcommon.InfoGovAction{},
			want:   `{"tag":"InfoAction"}`,
		},
		"no confidence": {
			action: &lcommon.NoConfidenceGovAction{},
			want:   `{"tag":"NoConfidence","contents":null}`,
		},
	} {
		got, err := (&NodeAdapter{}).governanceDescription(
			tc.action, &models.GovernanceProposal{},
		)
		require.NoError(t, err, name)
		require.JSONEq(t, tc.want, string(got), name)
	}
}

func stakeAccount(t *testing.T, bech32 string) *lcommon.Address {
	t.Helper()
	addr, err := lcommon.NewAddress(bech32)
	require.NoError(t, err)
	return &addr
}
