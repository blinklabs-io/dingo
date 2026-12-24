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
	"context"
	"fmt"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

func (s *ogmiosLedgerState) RewardAccounts(
	ctx context.Context,
	credentials []ogmios.StakeCredential,
) (ogmios.RewardAccounts, error) {
	var accounts ogmios.RewardAccounts
	era, err := s.shelleyEra(ctx)
	if err != nil {
		return accounts, err
	}
	// The ledger reads an empty credential set as every account in some of
	// these queries, so naming none is answered without asking it.
	if len(credentials) == 0 {
		return accounts, nil
	}
	stakeCreds := make([]olocalstatequery.StakeCredential, 0, len(credentials))
	creds := make([]lcommon.Credential, 0, len(credentials))
	for _, credential := range credentials {
		tag := uint64(lcommon.CredentialTypeAddrKeyHash)
		if credential.Script {
			tag = lcommon.CredentialTypeScriptHash
		}
		hash := lcommon.NewBlake2b224(credential.Hash[:])
		stakeCreds = append(stakeCreds, olocalstatequery.StakeCredential{
			Tag: tag, Bytes: hash,
		})
		creds = append(creds, lcommon.Credential{
			CredType: uint(tag), Credential: hash,
		})
	}
	set := cbor.NewSetType(stakeCreds, true)

	reply, err := s.shelleyQueryInEra(ctx, era,
		&olocalstatequery.ShelleyFilteredDelegationAndRewardAccountsQuery{
			Creds: set,
		},
	)
	if err != nil {
		return accounts, err
	}
	pair, ok := reply.([]any)
	if !ok || len(pair) != 2 {
		return accounts, fmt.Errorf("delegations query answered %T", reply)
	}
	pools, err := decodeCredentialMap[lcommon.Blake2b224](pair[0])
	if err != nil {
		return accounts, fmt.Errorf("decode delegations: %w", err)
	}
	rewards, err := decodeCredentialMap[uint64](pair[1])
	if err != nil {
		return accounts, fmt.Errorf("decode reward accounts: %w", err)
	}

	reply, err = s.shelleyQueryInEra(ctx, era,
		&olocalstatequery.ShelleyStakeDelegDepositsQuery{Creds: set},
	)
	if err != nil {
		return accounts, err
	}
	deposits, err := decodeCredentialMap[uint64](reply)
	if err != nil {
		return accounts, fmt.Errorf("decode deposits: %w", err)
	}

	var dreps map[olocalstatequery.StakeCredential]lcommon.Drep
	if era >= eras.ConwayEraDesc.Id {
		reply, err = s.shelleyQueryInEra(ctx, era,
			&olocalstatequery.ShelleyFilteredVoteDelegateesQuery{
				Credentials: cbor.NewSetType(creds, true),
			},
		)
		if err != nil {
			return accounts, err
		}
		dreps, err = decodeCredentialMap[lcommon.Drep](reply)
		if err != nil {
			return accounts, fmt.Errorf("decode vote delegations: %w", err)
		}
	}

	accounts.StakePools = make(map[ogmios.StakeCredential]lcommon.Blake2b224,
		len(pools))
	for credential, pool := range pools {
		accounts.StakePools[ogmiosCredential(credential)] = pool
	}
	accounts.Rewards = make(map[ogmios.StakeCredential]uint64, len(rewards))
	for credential, balance := range rewards {
		accounts.Rewards[ogmiosCredential(credential)] = balance
	}
	accounts.Deposits = make(map[ogmios.StakeCredential]uint64, len(deposits))
	for credential, deposit := range deposits {
		accounts.Deposits[ogmiosCredential(credential)] = deposit
	}
	accounts.DelegateRepresentatives = make(
		map[ogmios.StakeCredential]lcommon.Drep, len(dreps),
	)
	for credential, drep := range dreps {
		accounts.DelegateRepresentatives[ogmiosCredential(credential)] = drep
	}
	return accounts, nil
}

// decodeCredentialMap reads a credential-keyed map the ledger hands over
// already encoded, the way a client reads it.
func decodeCredentialMap[V any](
	reply any,
) (map[olocalstatequery.StakeCredential]V, error) {
	encoded, err := cbor.Encode(reply)
	if err != nil {
		return nil, err
	}
	var m map[olocalstatequery.StakeCredential]V
	if _, err := cbor.Decode(encoded, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func ogmiosCredential(
	credential olocalstatequery.StakeCredential,
) ogmios.StakeCredential {
	return ogmios.StakeCredential{
		Script: credential.Tag == lcommon.CredentialTypeScriptHash,
		Hash:   credential.Bytes,
	}
}
