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
	"slices"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// credentialOrigin names a credential's kind as the CredentialOrigin schema.
func credentialOrigin(credType uint) string {
	if credType == lcommon.CredentialTypeScriptHash {
		return "script"
	}
	return "verificationKey"
}

// encodeCredentialField renders a credential as Ogmios's encodeCredential
// does: the hash under field and its kind under "from".
func encodeCredentialField(
	field string,
	cred lcommon.Credential,
) map[string]any {
	return map[string]any{
		field:  cred.Credential.String(),
		"from": credentialOrigin(cred.CredType),
	}
}

func encodeCommitteeMember(cred lcommon.Credential) map[string]any {
	return encodeCredentialField("id", cred)
}

func encodeRegisteredDRep(cred lcommon.Credential) map[string]any {
	ret := encodeCredentialField("id", cred)
	ret["type"] = "registered"
	return ret
}

// stakeCredential returns the credential an address's staking part holds.
func stakeCredential(addr lcommon.Address) (lcommon.Credential, bool) {
	switch payload := addr.StakingPayload().(type) {
	case lcommon.AddressPayloadKeyHash:
		return lcommon.Credential{
			CredType:   lcommon.CredentialTypeAddrKeyHash,
			Credential: lcommon.CredentialHash(payload.Hash),
		}, true
	case lcommon.AddressPayloadScriptHash:
		return lcommon.Credential{
			CredType:   lcommon.CredentialTypeScriptHash,
			Credential: lcommon.CredentialHash(payload.Hash),
		}, true
	}
	return lcommon.Credential{}, false
}

func poolID(hash lcommon.Blake2b224) string {
	return lcommon.PoolId(hash).String()
}

// encodeVoter renders a voter as the GovernanceVoter schema.
func encodeVoter(voter lcommon.Voter) (map[string]any, bool) {
	hash := lcommon.NewBlake2b224(voter.Hash[:])
	switch voter.Type {
	case lcommon.VoterTypeConstitutionalCommitteeHotKeyHash:
		return voterWithOrigin("constitutionalCommittee", hash, false), true
	case lcommon.VoterTypeConstitutionalCommitteeHotScriptHash:
		return voterWithOrigin("constitutionalCommittee", hash, true), true
	case lcommon.VoterTypeDRepKeyHash:
		return voterWithOrigin("delegateRepresentative", hash, false), true
	case lcommon.VoterTypeDRepScriptHash:
		return voterWithOrigin("delegateRepresentative", hash, true), true
	case lcommon.VoterTypeStakingPoolKeyHash:
		return map[string]any{
			"role": "stakePoolOperator",
			"id":   poolID(hash),
		}, true
	}
	return nil, false
}

func voterWithOrigin(
	role string,
	hash lcommon.Blake2b224,
	script bool,
) map[string]any {
	from := "verificationKey"
	if script {
		from = "script"
	}
	return map[string]any{"role": role, "id": hash.String(), "from": from}
}

// txVoter finds the voter in tx's voting procedures whose credential hash is
// hash and whose role is one of types. Errors that name a voter by hash alone
// leave its role and credential kind to be read from the transaction.
func txVoter(
	tx lcommon.Transaction,
	hash lcommon.Blake2b224,
	types ...uint8,
) (lcommon.Voter, bool) {
	for voter := range tx.VotingProcedures() {
		if voter == nil || voter.Hash != [28]byte(hash) {
			continue
		}
		if slices.Contains(types, voter.Type) {
			return *voter, true
		}
	}
	return lcommon.Voter{}, false
}

func encodeGovActionID(id lcommon.GovActionId) map[string]any {
	return map[string]any{
		"transaction": map[string]any{
			"id": hex.EncodeToString(id.TransactionId[:]),
		},
		"index": id.GovActionIdx,
	}
}

// previousAction returns the purpose Ogmios names a governance action's
// chain by and the previous action it builds on. Actions outside a chain
// report false.
func previousAction(
	action lcommon.GovAction,
) (string, *lcommon.GovActionId, bool) {
	switch a := action.(type) {
	case *conway.ConwayParameterChangeGovAction:
		return "protocolParametersUpdate", a.ActionId, true
	case *dijkstra.DijkstraParameterChangeGovAction:
		return "protocolParametersUpdate", a.ActionId, true
	case lcommon.HardForkInitiationGovAction:
		return "hardForkInitiation", a.ActionId, true
	case *lcommon.HardForkInitiationGovAction:
		return "hardForkInitiation", a.ActionId, true
	case lcommon.UpdateCommitteeGovAction:
		return "constitutionalCommittee", a.ActionId, true
	case *lcommon.UpdateCommitteeGovAction:
		return "constitutionalCommittee", a.ActionId, true
	case lcommon.NoConfidenceGovAction:
		return "constitutionalCommittee", a.ActionId, true
	case *lcommon.NoConfidenceGovAction:
		return "constitutionalCommittee", a.ActionId, true
	case lcommon.NewConstitutionGovAction:
		return "constitution", a.ActionId, true
	case *lcommon.NewConstitutionGovAction:
		return "constitution", a.ActionId, true
	}
	return "", nil, false
}

// invalidPreviousProposals lists the proposals in tx that build on id, as
// Ogmios's InvalidOrMissingPreviousProposals entries. The ledger also names
// a purpose chain's root for a proposal that declares no predecessor while
// the root is set, without naming the purpose. When no proposal builds on
// id, the proposals without a predecessor are listed only if they share one
// purpose; otherwise the failing one cannot be told apart and nil is
// returned.
func invalidPreviousProposals(
	tx lcommon.Transaction,
	id lcommon.GovActionId,
) []any {
	var building, rootless []any
	rootlessPurposes := map[string]struct{}{}
	for _, proposal := range tx.ProposalProcedures() {
		purpose, previous, ok := previousAction(proposal.GovAction())
		if !ok {
			continue
		}
		anchor := proposal.Anchor()
		entry := map[string]any{
			"metadata": map[string]any{
				"url":  anchor.Url,
				"hash": hex.EncodeToString(anchor.DataHash[:]),
			},
			"type": purpose,
		}
		switch {
		case previous == nil:
			rootless = append(rootless, entry)
			rootlessPurposes[purpose] = struct{}{}
		case *previous == id:
			entry["invalidPreviousProposal"] = encodeGovActionID(*previous)
			building = append(building, entry)
		}
	}
	if len(building) > 0 {
		return building
	}
	if len(rootlessPurposes) > 1 {
		return nil
	}
	return rootless
}
