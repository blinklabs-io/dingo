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
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// RewardAccounts is what the ledger holds for some stake credentials, each
// map keyed by the credentials it knows something about.
type RewardAccounts struct {
	// StakePools are the pools the credentials delegate to.
	StakePools map[StakeCredential]lcommon.Blake2b224
	// Rewards are the balances of the credentials' reward accounts.
	Rewards map[StakeCredential]uint64
	// Deposits are the deposits paid to register the credentials.
	Deposits map[StakeCredential]uint64
	// DelegateRepresentatives are the DReps the credentials delegate their
	// votes to. Before Conway there are none.
	DelegateRepresentatives map[StakeCredential]lcommon.Drep
}

func (l *ledgerState) rewardAccountSummaries(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	credentials, fault := decodeRewardAccountSummariesParams(raw)
	if fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		accounts, err := state.RewardAccounts(ctx, credentials)
		if err != nil {
			return nil, err
		}
		return encodeRewardAccountSummaries(accounts)
	})
}

func decodeRewardAccountSummariesParams(
	raw json.RawMessage,
) ([]StakeCredential, *rpcError) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return nil, paramsRejected(
			"Error in $.params: parsing rewardAccountSummaries failed, " +
				"expected Object, but encountered " + jsonKind(raw),
		)
	}
	credentials, fault := decodeCredentialLists(params)
	if fault != nil {
		return nil, fault
	}
	slices.SortFunc(credentials, compareStakeCredential)
	return slices.Compact(credentials), nil
}

// compareStakeCredential orders credentials as the ledger's Credential does:
// script hashes before key hashes, each by hash.
func compareStakeCredential(a, b StakeCredential) int {
	if a.Script != b.Script {
		if a.Script {
			return -1
		}
		return 1
	}
	return bytes.Compare(a.Hash[:], b.Hash[:])
}

// encodeRewardAccountSummaries merges the accounts as Ogmios does. Only a
// registered credential, one with a deposit, is listed, and only when it
// delegates to a pool and holds a reward account, or delegates its votes.
// Ogmios takes the balance from the pool delegation's side of the merge, so a
// credential that delegates only its votes is listed with no rewards.
func encodeRewardAccountSummaries(
	accounts RewardAccounts,
) ([]map[string]any, error) {
	credentials := slices.SortedFunc(
		maps.Keys(accounts.Deposits), compareStakeCredential,
	)
	ret := make([]map[string]any, 0, len(credentials))
	for _, credential := range credentials {
		pool, delegated := accounts.StakePools[credential]
		rewards, registered := accounts.Rewards[credential]
		drep, voting := accounts.DelegateRepresentatives[credential]
		withPool := delegated && registered
		if !withPool && !voting {
			continue
		}
		from := "verificationKey"
		if credential.Script {
			from = "script"
		}
		summary := map[string]any{
			"credential": hex.EncodeToString(credential.Hash[:]),
			"from":       from,
			"deposit":    lovelaceJSON(accounts.Deposits[credential]),
		}
		if withPool {
			summary["stakePool"] = map[string]any{
				"id": lcommon.PoolId(pool).String(),
			}
		} else {
			rewards = 0
		}
		summary["rewards"] = lovelaceJSON(rewards)
		if voting {
			encoded, err := encodeDRep(drep)
			if err != nil {
				return nil, err
			}
			summary["delegateRepresentative"] = encoded
		}
		ret = append(ret, summary)
	}
	return ret, nil
}

func lovelaceJSON(lovelace uint64) map[string]any {
	return map[string]any{"ada": map[string]any{"lovelace": lovelace}}
}
