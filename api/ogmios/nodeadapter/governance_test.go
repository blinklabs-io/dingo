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

package nodeadapter

import (
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

func TestOgmiosGovernanceQueriesAreUnavailableBeforeConway(t *testing.T) {
	t.Parallel()
	for _, era := range []uint{eras.ByronEraDesc.Id, eras.BabbageEraDesc.Id} {
		state, backend := acquireTip(t, map[string]any{"era": era})
		_, err := state.Constitution(t.Context())
		require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
		_, err = state.ConstitutionalCommittee(t.Context())
		require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
		_, err = state.GovernanceProposals(t.Context())
		require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
		_, err = state.DelegateRepresentatives(t.Context(), nil)
		require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
		for _, asked := range backend.view(0).asked {
			require.Contains(
				t, []string{"era", "point"}, ogmiosQueryName(asked),
				"nothing was asked of the ledger",
			)
		}
	}
}

func TestOgmiosConstitutionReadsTheLedgerAnchorAndGuardrails(t *testing.T) {
	t.Parallel()
	anchor := lcommon.GovAnchor{Url: "https://example.com/c", DataHash: [32]byte{1}}
	rails := make([]byte, 28)
	rails[0] = 9
	for _, guardrails := range [][]byte{rails, nil} {
		state, backend := acquireTip(t, map[string]any{
			"era": eras.ConwayEraDesc.Id,
			"constitution": []any{olocalstatequery.ConstitutionResult{
				Anchor: anchor, ScriptHash: guardrails,
			}},
		})
		got, err := state.Constitution(t.Context())
		require.NoError(t, err)
		require.Equal(t, anchor, got.Anchor)
		require.Equal(t, guardrails, got.Guardrails)
		var asked []string
		for _, query := range backend.view(0).asked {
			asked = append(asked, ogmiosQueryName(query))
		}
		require.Contains(t, asked, "constitution")
	}
}

func TestOgmiosGovernanceProposalsNameEachVoterByRole(t *testing.T) {
	t.Parallel()
	account, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet, nil,
		make([]byte, 28),
	)
	require.NoError(t, err)
	procedure := &conway.ConwayProposalProcedure{
		PPDeposit:       100,
		PPRewardAccount: account,
		PPGovAction: conway.ConwayGovAction{
			Type: uint(lcommon.GovActionTypeInfo),
			Action: &lcommon.InfoGovAction{
				Type: uint(lcommon.GovActionTypeInfo),
			},
		},
	}
	encoded, err := cbor.Encode(procedure)
	require.NoError(t, err)
	id := lcommon.GovActionId{GovActionIdx: 2}
	id.TransactionId[0] = 1
	hash := lcommon.Blake2b224{5}
	key := olocalstatequery.StakeCredential{
		Tag: lcommon.CredentialTypeAddrKeyHash, Bytes: hash,
	}
	script := olocalstatequery.StakeCredential{
		Tag: lcommon.CredentialTypeScriptHash, Bytes: hash,
	}
	null := cbor.RawMessage{0xf6}
	state, _ := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"govstate": []any{olocalstatequery.GovStateResult{
			Proposals: []olocalstatequery.GovActionState{{
				Id: id,
				CommitteeVotes: map[olocalstatequery.StakeCredential]lcommon.Vote{
					script: lcommon.Vote(lcommon.GovVoteYes),
				},
				DRepVotes: map[olocalstatequery.StakeCredential]lcommon.Vote{
					key:    lcommon.Vote(lcommon.GovVoteNo),
					script: lcommon.Vote(lcommon.GovVoteAbstain),
				},
				SPOVotes: map[lcommon.Blake2b224]lcommon.Vote{
					hash: lcommon.Vote(lcommon.GovVoteYes),
				},
				ProposalProcedure: encoded,
				ProposedIn:        4,
				ExpiresAfter:      10,
			}},
			CurrentPParams:   null,
			PrevPParams:      null,
			FuturePParams:    null,
			DRepPulsingState: null,
		}},
	})
	got, err := state.GovernanceProposals(t.Context())
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, id, got[0].ID)
	require.Equal(t, uint64(4), got[0].Since)
	require.Equal(t, uint64(10), got[0].Until)
	require.Equal(t, uint64(100), got[0].Procedure.Deposit())
	require.IsType(t, &lcommon.InfoGovAction{}, got[0].Procedure.GovAction())
	require.ElementsMatch(t, []ogmios.GovernanceVote{
		{
			Voter: lcommon.Voter{
				Type: lcommon.VoterTypeConstitutionalCommitteeHotScriptHash,
				Hash: hash,
			},
			Vote: lcommon.GovVoteYes,
		},
		{
			Voter: lcommon.Voter{Type: lcommon.VoterTypeDRepKeyHash, Hash: hash},
			Vote:  lcommon.GovVoteNo,
		},
		{
			Voter: lcommon.Voter{Type: lcommon.VoterTypeDRepScriptHash, Hash: hash},
			Vote:  lcommon.GovVoteAbstain,
		},
		{
			Voter: lcommon.Voter{Type: lcommon.VoterTypeStakingPoolKeyHash, Hash: hash},
			Vote:  lcommon.GovVoteYes,
		},
	}, got[0].Votes)
}

func TestOgmiosConstitutionalCommitteeAsksForEveryMember(t *testing.T) {
	t.Parallel()
	hot := lcommon.Credential{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: lcommon.CredentialHash{7},
	}
	anchor := lcommon.GovAnchor{Url: "https://example.com"}
	expiry, adjusted := uint64(40), uint64(50)
	authorized := olocalstatequery.StakeCredential{Bytes: lcommon.Blake2b224{1}}
	resigned := olocalstatequery.StakeCredential{
		Tag: lcommon.CredentialTypeScriptHash, Bytes: lcommon.Blake2b224{2},
	}
	elected := olocalstatequery.StakeCredential{Bytes: lcommon.Blake2b224{3}}
	state, backend := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"committee": []any{olocalstatequery.CommitteeMembersStateResult{
			Members: map[olocalstatequery.StakeCredential]olocalstatequery.CommitteeMemberState{
				authorized: {
					HotCredStatus: olocalstatequery.HotCredAuthStatusValue{
						Status: olocalstatequery.HotCredAuthorized, Credential: &hot,
					},
					Status: olocalstatequery.MemberStatusActive,
					Expiry: &expiry,
					NextEpochChange: olocalstatequery.NextEpochChangeValue{
						Change:        olocalstatequery.NextEpochTermAdjusted,
						AdjustedEpoch: &adjusted,
					},
				},
				resigned: {
					HotCredStatus: olocalstatequery.HotCredAuthStatusValue{
						Status: olocalstatequery.HotCredResigned, Anchor: &anchor,
					},
					Status: olocalstatequery.MemberStatusExpired,
					NextEpochChange: olocalstatequery.NextEpochChangeValue{
						Change: olocalstatequery.NextEpochToBeExpired,
					},
				},
				elected: {
					HotCredStatus: olocalstatequery.HotCredAuthStatusValue{
						Status: olocalstatequery.HotCredNotAuthorized,
					},
					Status: olocalstatequery.MemberStatusUnrecognized,
					NextEpochChange: olocalstatequery.NextEpochChangeValue{
						Change: olocalstatequery.NextEpochToBeEnacted,
					},
				},
			},
			Threshold: &cbor.Rat{Rat: big.NewRat(2, 3)},
		}},
	})
	got, err := state.ConstitutionalCommittee(t.Context())
	require.NoError(t, err)
	require.Equal(t, big.NewRat(2, 3), got.Quorum)
	require.ElementsMatch(t, []ogmios.CommitteeMember{
		{
			ID: lcommon.Credential{Credential: lcommon.CredentialHash{1}},
			Delegate: ogmios.CommitteeDelegate{
				Status: ogmios.CommitteeDelegateAuthorized, Hot: &hot,
			},
			Status:  ogmios.CommitteeMemberActive,
			Mandate: &expiry,
			Next: &ogmios.CommitteeNextChange{
				Change: ogmios.CommitteeAdjustingMandate, Mandate: 50,
			},
		},
		{
			ID: lcommon.Credential{
				CredType:   lcommon.CredentialTypeScriptHash,
				Credential: lcommon.CredentialHash{2},
			},
			Delegate: ogmios.CommitteeDelegate{
				Status: ogmios.CommitteeDelegateResigned, Metadata: &anchor,
			},
			Status: ogmios.CommitteeMemberExpired,
			Next:   &ogmios.CommitteeNextChange{Change: ogmios.CommitteeExpiring},
		},
		{
			ID:       lcommon.Credential{Credential: lcommon.CredentialHash{3}},
			Delegate: ogmios.CommitteeDelegate{Status: ogmios.CommitteeDelegateNone},
			Status:   ogmios.CommitteeMemberUnrecognized,
			Next:     &ogmios.CommitteeNextChange{Change: ogmios.CommitteeToBeEnacted},
		},
	}, got.Members)
	for _, query := range backend.view(0).asked {
		if ogmiosQueryName(query) != "committee" {
			continue
		}
		q := query.(*olocalstatequery.BlockQuery).Query.(*olocalstatequery.ShelleyQuery).
			Query.(*olocalstatequery.ShelleyCommitteeMembersStateQuery)
		require.Empty(t, q.ColdCreds.Items())
		require.Empty(t, q.HotCreds.Items())
		require.Empty(t, q.MemberStatus.Items())
	}
}

func TestOgmiosDelegateRepresentativesAskForTheNamedAndPredefinedDReps(
	t *testing.T,
) {
	t.Parallel()
	key := lcommon.Credential{Credential: lcommon.CredentialHash{1}}
	script := lcommon.Credential{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: lcommon.CredentialHash{2},
	}
	keyDRep := lcommon.Drep{
		Type: lcommon.DrepTypeAddrKeyHash, Credential: key.Credential[:],
	}
	delegator := lcommon.Credential{Credential: lcommon.CredentialHash{9}}
	// The ledger answers each query as a one-element array around the
	// answer's raw CBOR, which is what the node-to-client protocol carries.
	ledgerReply := func(result any) []any {
		encoded, err := cbor.Encode(result)
		require.NoError(t, err)
		require.Equal(t, byte(0x81), encoded[0])
		return []any{cbor.RawMessage(encoded[1:])}
	}
	delegations := olocalstatequery.DRepDelegationsResult{{
		Drep: keyDRep, Delegators: []lcommon.Credential{delegator},
	}}
	stakeDistr := olocalstatequery.DRepStakeDistrResult{{Drep: keyDRep, Stake: 70}}
	stateEncoded, err := cbor.Encode(olocalstatequery.DRepStateResult{
		{Bytes: lcommon.Blake2b224{1}}: {Expiry: 20, Deposit: 500},
	})
	require.NoError(t, err)
	replies := map[string]any{
		"era":        eras.ConwayEraDesc.Id,
		"drepdelegs": ledgerReply(delegations),
		"drepstate":  []any{cbor.RawMessage(stateEncoded)},
		"drepdistr":  ledgerReply(stakeDistr),
	}
	asked := func(
		backend *ogmiosTestBackend,
	) (delegs, distr []lcommon.Drep, creds []lcommon.Credential) {
		for _, query := range backend.view(0).asked {
			block, ok := query.(*olocalstatequery.BlockQuery)
			if !ok {
				continue
			}
			shelley, ok := block.Query.(*olocalstatequery.ShelleyQuery)
			if !ok {
				continue
			}
			switch q := shelley.Query.(type) {
			case *olocalstatequery.ShelleyDRepDelegationsQuery:
				delegs = q.DReps.Items()
			case *olocalstatequery.ShelleyDRepStakeDistrQuery:
				distr = q.DReps.Items()
			case *olocalstatequery.ShelleyDRepStateQuery:
				creds = q.Credentials.Items()
			}
		}
		return delegs, distr, creds
	}

	state, backend := acquireTip(t, replies)
	got, err := state.DelegateRepresentatives(
		t.Context(), []lcommon.Credential{script, key},
	)
	require.NoError(t, err)
	require.Len(t, got.Delegations, 1)
	require.Equal(t, keyDRep, got.Delegations[0].DRep)
	require.Len(t, got.Delegations[0].Delegators, 1)
	require.Equal(t, delegator.Credential, got.Delegations[0].Delegators[0].Credential)
	require.Equal(t, []ogmios.DRepStake{{DRep: keyDRep, Stake: 70}}, got.Stake)
	require.Equal(t, []ogmios.DRepRegistration{{
		ID: key, Mandate: 20, Deposit: 500,
	}}, got.Registrations)
	delegs, distr, creds := asked(backend)
	want := []lcommon.Drep{
		{Type: lcommon.DrepTypeScriptHash, Credential: script.Credential[:]},
		{Type: lcommon.DrepTypeAddrKeyHash, Credential: key.Credential[:]},
		{Type: lcommon.DrepTypeAbstain},
		{Type: lcommon.DrepTypeNoConfidence},
	}
	require.ElementsMatch(t, want, delegs)
	require.ElementsMatch(t, want, distr)
	require.ElementsMatch(t, []lcommon.Credential{script, key}, creds)

	// Naming no credential asks for every DRep, which the ledger reads from
	// an empty set; the predefined ones are not named either.
	state, backend = acquireTip(t, replies)
	_, err = state.DelegateRepresentatives(t.Context(), nil)
	require.NoError(t, err)
	delegs, distr, creds = asked(backend)
	require.Empty(t, delegs)
	require.Empty(t, distr)
	require.Empty(t, creds)
}
