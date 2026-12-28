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

package ogmios

import (
	"encoding/hex"
	"math/big"
	"strings"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

func govCredential(script bool, b byte) lcommon.Credential {
	credType := uint(lcommon.CredentialTypeAddrKeyHash)
	if script {
		credType = lcommon.CredentialTypeScriptHash
	}
	var hash lcommon.Blake2b224
	hash[0] = b
	return lcommon.Credential{CredType: credType, Credential: hash}
}

func govHex(b byte, size int) string {
	return hex.EncodeToString([]byte{b}) + strings.Repeat("00", size-1)
}

func govAnchor(b byte) lcommon.GovAnchor {
	var hash [32]byte
	hash[0] = b
	return lcommon.GovAnchor{Url: "https://example.com/" + string(rune('a'+b)), DataHash: hash}
}

func govActionID(b byte, index uint32) lcommon.GovActionId {
	var id lcommon.GovActionId
	id.TransactionId[0] = b
	id.GovActionIdx = index
	return id
}

func govActionIDJSON(b byte, index string) string {
	return `{"transaction":{"id":"` + govHex(b, 32) + `"},"index":` + index + `}`
}

func TestGovernanceQueriesAnswerTheEraFailureBeforeConway(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	source.state(0).failed = ErrLedgerUnavailableInEra
	for _, method := range []string{
		"constitution", "constitutionalCommittee", "governanceProposals",
		"delegateRepresentatives",
	} {
		reply := s.call("queryLedgerState/"+method, "")
		require.Contains(t, reply, `"code":2002`, method)
	}
}

func TestConstitutionIsWrittenAsOgmiosWritesIt(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	anchor := govAnchor(1)
	source.state(0).constitution = Constitution{Anchor: anchor}
	s.requireResult(
		"queryLedgerState/constitution", `{}`,
		`{"metadata":{"url":"`+anchor.Url+`","hash":"`+govHex(1, 32)+`"},`+
			`"guardrails":null}`,
	)
	rails := make([]byte, 28)
	rails[0] = 9
	source.state(0).constitution.Guardrails = rails
	s.requireResult(
		"queryLedgerState/constitution", ``,
		`{"metadata":{"url":"`+anchor.Url+`","hash":"`+govHex(1, 32)+`"},`+
			`"guardrails":{"hash":"`+govHex(9, 28)+`"}}`,
	)
	reply := s.call("queryLedgerState/constitution", `{"x":1}`)
	require.Contains(t, reply, `Invalid request: Error in $.params: empty.`)
	reply = s.call("queryLedgerState/constitution", `[]`)
	require.Contains(t, reply, "Invalid request: Error in $.params: parsing "+
		"constitution failed, expected Object, but encountered Array.")
}

func TestConstitutionalCommitteeListsMembersInLedgerOrder(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	hot := govCredential(true, 7)
	resigned := govAnchor(2)
	mandate := uint64(40)
	source.state(0).committee = ConstitutionalCommittee{
		Members: []CommitteeMember{
			{
				ID:       govCredential(false, 1),
				Delegate: CommitteeDelegate{Status: CommitteeDelegateNone},
				Status:   CommitteeMemberExpired,
				Next:     &CommitteeNextChange{Change: CommitteeToBeRemoved},
			},
			{
				ID: govCredential(true, 3),
				Delegate: CommitteeDelegate{
					Status: CommitteeDelegateAuthorized, Hot: &hot,
				},
				Status:  CommitteeMemberActive,
				Mandate: &mandate,
				Next: &CommitteeNextChange{
					Change: CommitteeAdjustingMandate, Mandate: 50,
				},
			},
			{
				ID: govCredential(false, 0),
				Delegate: CommitteeDelegate{
					Status: CommitteeDelegateResigned, Metadata: &resigned,
				},
				Status: CommitteeMemberUnrecognized,
			},
		},
		Quorum: big.NewRat(4, 6),
	}
	// Script credentials sort before key credentials, as the ledger's
	// derived order puts them.
	s.requireResult("queryLedgerState/constitutionalCommittee", `{}`, `{
		"members":[
			{"id":"`+govHex(3, 28)+`","from":"script",
			 "delegate":{"status":"authorized","id":"`+govHex(7, 28)+`","from":"script"},
			 "status":"active","mandate":{"epoch":40},
			 "next":{"change":"adjustingMandate","mandate":{"epoch":50}}},
			{"id":"`+govHex(0, 28)+`","from":"verificationKey",
			 "delegate":{"status":"resigned","metadata":{"url":"`+resigned.Url+
		`","hash":"`+govHex(2, 32)+`"}},
			 "status":"unrecognized"},
			{"id":"`+govHex(1, 28)+`","from":"verificationKey",
			 "delegate":{"status":"none"},"status":"expired",
			 "next":{"change":"toBeRemoved"}}
		],
		"quorum":"2/3"}`)
	source.state(0).committee = ConstitutionalCommittee{}
	s.requireResult(
		"queryLedgerState/constitutionalCommittee", ``,
		`{"members":[],"quorum":null}`,
	)
}

func govProposal(
	t *testing.T,
	id lcommon.GovActionId,
	votes ...GovernanceVote,
) GovernanceProposal {
	t.Helper()
	account, err := lcommon.NewAddressFromBytes(
		append([]byte{0xe0}, make([]byte, 28)...),
	)
	require.NoError(t, err)
	return GovernanceProposal{
		ID: id,
		Procedure: conway.ConwayProposalProcedure{
			PPDeposit:       100,
			PPRewardAccount: account,
			PPGovAction: conway.ConwayGovAction{
				Type:   uint(lcommon.GovActionTypeInfo),
				Action: &lcommon.InfoGovAction{Type: uint(lcommon.GovActionTypeInfo)},
			},
			PPAnchor: govAnchor(3),
		},
		Since: 4,
		Until: 10,
		Votes: votes,
	}
}

func govProposalJSON(t *testing.T, b byte, index, votes string) string {
	t.Helper()
	account, err := lcommon.NewAddressFromBytes(
		append([]byte{0xe0}, make([]byte, 28)...),
	)
	require.NoError(t, err)
	anchor := govAnchor(3)
	return `{"proposal":` + govActionIDJSON(b, index) + `,` +
		`"deposit":{"ada":{"lovelace":100}},` +
		`"returnAccount":"` + account.String() + `",` +
		`"metadata":{"url":"` + anchor.Url + `","hash":"` + govHex(3, 32) + `"},` +
		`"action":{"type":"information"},` +
		`"since":{"epoch":4},"until":{"epoch":10},"votes":[` + votes + `]}`
}

func TestGovernanceProposalsKeepLedgerOrderUnlessFiltered(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	var voter [28]byte
	voter[0] = 5
	source.state(0).proposals = []GovernanceProposal{
		govProposal(t, govActionID(2, 0),
			GovernanceVote{
				Voter: lcommon.Voter{Type: lcommon.VoterTypeStakingPoolKeyHash, Hash: voter},
				Vote:  lcommon.GovVoteAbstain,
			},
			GovernanceVote{
				Voter: lcommon.Voter{Type: lcommon.VoterTypeDRepKeyHash, Hash: voter},
				Vote:  lcommon.GovVoteNo,
			},
			GovernanceVote{
				Voter: lcommon.Voter{
					Type: lcommon.VoterTypeConstitutionalCommitteeHotScriptHash,
					Hash: voter,
				},
				Vote: lcommon.GovVoteYes,
			},
		),
		govProposal(t, govActionID(1, 3)),
		govProposal(t, govActionID(1, 1)),
	}
	pool := lcommon.PoolId(voter).String()
	votes := `{"issuer":{"role":"constitutionalCommittee","id":"` +
		govHex(5, 28) + `","from":"script"},"vote":"yes"},` +
		`{"issuer":{"role":"delegateRepresentative","id":"` + govHex(5, 28) +
		`","from":"verificationKey"},"vote":"no"},` +
		`{"issuer":{"role":"stakePoolOperator","id":"` + pool +
		`"},"vote":"abstain"}`
	// The whole list is in the ledger's order and votes in voter order.
	s.requireResult("queryLedgerState/governanceProposals", `{}`, `[`+
		govProposalJSON(t, 2, "0", votes)+`,`+
		govProposalJSON(t, 1, "3", "")+`,`+
		govProposalJSON(t, 1, "1", "")+`]`)
	// A filter lists the proposals it names, once each, in ID order.
	s.requireResult("queryLedgerState/governanceProposals", `{"proposals":[`+
		govActionIDJSON(2, "0")+`,`+govActionIDJSON(1, "1")+`,`+
		govActionIDJSON(2, "0")+`,`+govActionIDJSON(9, "0")+`]}`, `[`+
		govProposalJSON(t, 1, "1", "")+`,`+
		govProposalJSON(t, 2, "0", votes)+`]`)
	s.requireResult(
		"queryLedgerState/governanceProposals", `{"proposals":[]}`, `[]`,
	)
}

func TestGovernanceProposalsRejectWhatTheyCannotRead(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	empty := "Error in $.params: empty"
	for params, message := range map[string]string{
		`5`: "Error in $.params: parsing governanceProposals failed, " +
			"expected Object, but encountered Number",
		`{"other":1}`:        empty,
		`{"proposals":null}`: empty,
		`{"proposals":{}}`:   empty,
		`{"proposals":[5]}`:  empty,
		`{"proposals":[{"transaction":{"id":"ab"},"index":0}]}`:                    empty,
		`{"proposals":[` + govActionIDJSON(1, "65536") + `]}`:                      empty,
		`{"proposals":[` + govActionIDJSON(1, "-1") + `]}`:                         empty,
		`{"proposals":[{"transaction":"` + govHex(1, 32) + `","index":0}]}`:        empty,
		`{"proposals":[` + govActionIDJSON(1, `"0"`) + `]}`:                        empty,
		`{"proposals":[{"TRANSACTION":{"id":"` + govHex(1, 32) + `"},"index":0}]}`: empty,
		`{"proposals":[{"transaction":{"ID":"` + govHex(1, 32) + `"},"index":0}]}`: empty,
		`{"proposals":[{"transaction":{"id":"` + govHex(1, 32) + `"},"Index":0}]}`: empty,
	} {
		reply := s.call("queryLedgerState/governanceProposals", params)
		require.Contains(t, reply, `"code":-32600`, params)
		require.Contains(
			t, reply, `"message":"Invalid request: `+message+`."`, params,
		)
	}
}

func TestDelegateRepresentativesMergeAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	staked, unstaked, unregistered := govCredential(false, 1),
		govCredential(true, 2), govCredential(false, 3)
	drepOf := func(c lcommon.Credential) lcommon.Drep {
		t := lcommon.DrepTypeAddrKeyHash
		if c.CredType == lcommon.CredentialTypeScriptHash {
			t = lcommon.DrepTypeScriptHash
		}
		return lcommon.Drep{Type: t, Credential: c.Credential[:]}
	}
	delegatorA, delegatorB := govCredential(false, 8), govCredential(true, 9)
	metadata := govAnchor(4)
	source.state(0).dreps = DelegateRepresentatives{
		Delegations: []DRepDelegators{
			{DRep: drepOf(staked), Delegators: []lcommon.Credential{delegatorA, delegatorB}},
			// Delegations to AlwaysAbstain with no stake behind them are not
			// listed.
			{DRep: lcommon.Drep{Type: lcommon.DrepTypeAbstain}, Delegators: []lcommon.Credential{delegatorA}},
			{DRep: lcommon.Drep{Type: lcommon.DrepTypeNoConfidence}, Delegators: []lcommon.Credential{delegatorB}},
		},
		Registrations: []DRepRegistration{
			{ID: staked, Mandate: 20, Deposit: 500, Metadata: &metadata},
			// With no delegations answered, the state's own are listed.
			{ID: unstaked, Mandate: 21, Deposit: 500, Delegators: []lcommon.Credential{delegatorA}},
		},
		Stake: []DRepStake{
			{DRep: drepOf(staked), Stake: 70},
			// A credential with stake and no registration is not listed.
			{DRep: drepOf(unregistered), Stake: 30},
			{DRep: lcommon.Drep{Type: lcommon.DrepTypeNoConfidence}, Stake: 0},
		},
	}
	delegator := func(c lcommon.Credential) string {
		from := "verificationKey"
		if c.CredType == lcommon.CredentialTypeScriptHash {
			from = "script"
		}
		return `{"credential":"` + hex.EncodeToString(c.Credential[:]) +
			`","from":"` + from + `"}`
	}
	s.requireResult("queryLedgerState/delegateRepresentatives", `{}`, `[
		{"type":"registered","id":"`+govHex(1, 28)+`","from":"verificationKey",
		 "mandate":{"epoch":20},"deposit":{"ada":{"lovelace":500}},
		 "stake":{"ada":{"lovelace":70}},
		 "metadata":{"url":"`+metadata.Url+`","hash":"`+govHex(4, 32)+`"},
		 "delegators":[`+delegator(delegatorB)+`,`+delegator(delegatorA)+`]},
		{"type":"registered","id":"`+govHex(2, 28)+`","from":"script",
		 "mandate":{"epoch":21},"deposit":{"ada":{"lovelace":500}},
		 "stake":{"ada":{"lovelace":0}},"delegators":[`+delegator(delegatorA)+`]},
		{"type":"abstain","stake":{"ada":{"lovelace":0}},"delegators":[]},
		{"type":"noConfidence","stake":{"ada":{"lovelace":0}},
		 "delegators":[`+delegator(delegatorB)+`]}
	]`)
}

func TestDelegateRepresentativesReadTheCredentialsAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	key, script := govCredential(false, 1), govCredential(true, 2)
	for _, params := range []string{
		``,
		`{}`,
		`{"keys":null}`,
		`{"keys":["` + govHex(1, 28) + `"],"scripts":["` + govHex(2, 28) + `"]}`,
		// The bech32 prefix says what the hash is, whichever list holds it.
		`{"scripts":["` + bech32Of(t, "drep_vkh", key.Credential[:]) + `"],` +
			`"keys":["` + bech32Of(t, "drep_script", script.Credential[:]) +
			`","` + govHex(1, 28) + `"]}`,
	} {
		reply := s.call("queryLedgerState/delegateRepresentatives", params)
		require.NotContains(t, reply, `"error"`, params)
	}
	both := []lcommon.Credential{script, key}
	require.Equal(t, [][]lcommon.Credential{
		nil, nil, nil, both, both,
	}, source.state(0).drepRequests)

	help := "Error in $.params: Unable to decode credential. It must be " +
		"either a base16-encoded key hash, script hash or a bech32-encoded " +
		"key hash or script hash with one of the following respective " +
		"prefixes: drep_vkh, drep_script"
	for params, message := range map[string]string{
		`[]`: "Error in $.params: parsing delegateRepresentatives failed, " +
			"expected Object, but encountered Array",
		`{"keys":"x"}`: "Error in $.params.keys: parsing [] failed, " +
			"expected Array, but encountered String",
		`{"keys":[5]}`: "Error in $.params: parsing DRepCredential " +
			"failed, expected String, but encountered Number",
		`{"keys":["ab"]}`: help,
		`{"keys":["` + bech32Of(t, "drep", key.Credential[:]) + `"]}`:    help,
		`{"keys":["` + bech32Of(t, "drep_vkh", make([]byte, 29)) + `"]}`: help,
		// Members are read in Aeson's value order, strings before numbers.
		`{"keys":[5,"zz"]}`: help,
	} {
		reply := s.call("queryLedgerState/delegateRepresentatives", params)
		require.Contains(t, reply, `"code":-32600`, params)
		require.Contains(
			t, reply, `"message":"Invalid request: `+message+`."`, params,
		)
	}
	require.Len(t, source.state(0).drepRequests, 5, "nothing reached the ledger")
}

func TestDumpIsRefusedAfterItsParamsAreRead(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	for params, message := range map[string]string{
		``:            `Error in $.params: key \"to\" not found`,
		`{}`:          `Error in $.params: key \"to\" not found`,
		`[]`:          "Error in $.params: parsing dump failed, expected Object, but encountered Array",
		`{"to":null}`: "Error in $.params.to: expected String, but encountered Null",
		`{"to":5}`:    "Error in $.params.to: expected String, but encountered Number",
	} {
		reply := s.call("queryLedgerState/dump", params)
		require.Contains(t, reply, `"code":-32600`, params)
		require.Contains(
			t, reply, `"message":"Invalid request: `+message+`."`, params,
		)
	}
	reply := s.call("queryLedgerState/dump", `{"to":"state.cbor"}`)
	require.Contains(t, reply, `"code":-32603`)
	require.Contains(t, reply, "dump is unavailable")
}
