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
	"testing"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

func encodedCredentialMap[V any](
	t *testing.T,
	m map[olocalstatequery.StakeCredential]V,
) cbor.RawMessage {
	t.Helper()
	enc, err := cbor.Encode(m)
	require.NoError(t, err)
	return cbor.RawMessage(enc)
}

func TestOgmiosRewardAccountsAskTheLedgerForEachPart(t *testing.T) {
	t.Parallel()
	key := ogmios.StakeCredential{Hash: [28]byte{1}}
	script := ogmios.StakeCredential{Script: true, Hash: [28]byte{2}}
	keyCred := olocalstatequery.StakeCredential{
		Tag: 0, Bytes: lcommon.NewBlake2b224(key.Hash[:]),
	}
	scriptCred := olocalstatequery.StakeCredential{
		Tag: 1, Bytes: lcommon.NewBlake2b224(script.Hash[:]),
	}
	var pool lcommon.Blake2b224
	pool[0] = 0x77
	drep := lcommon.Drep{Type: lcommon.DrepTypeAbstain}
	replies := map[string]any{
		"delegations": []any{[]any{
			encodedCredentialMap(t,
				map[olocalstatequery.StakeCredential]lcommon.Blake2b224{
					keyCred: pool,
				}),
			encodedCredentialMap(t, map[olocalstatequery.StakeCredential]uint64{
				keyCred: 18446744073709551615, scriptCred: 5,
			}),
		}},
		"deposits": []any{encodedCredentialMap(t,
			map[olocalstatequery.StakeCredential]uint64{keyCred: 2})},
		"votedelegatees": []any{encodedCredentialMap(t,
			map[olocalstatequery.StakeCredential]lcommon.Drep{scriptCred: drep})},
	}
	for era, votes := range map[uint]bool{
		eras.BabbageEraDesc.Id: false,
		eras.ConwayEraDesc.Id:  true,
	} {
		replies["era"] = era
		state, backend := acquireTip(t, replies)
		got, err := state.RewardAccounts(
			t.Context(), []ogmios.StakeCredential{script, key},
		)
		require.NoError(t, err)
		want := ogmios.RewardAccounts{
			StakePools: map[ogmios.StakeCredential]lcommon.Blake2b224{
				key: pool,
			},
			Rewards: map[ogmios.StakeCredential]uint64{
				key: 18446744073709551615, script: 5,
			},
			Deposits:                map[ogmios.StakeCredential]uint64{key: 2},
			DelegateRepresentatives: map[ogmios.StakeCredential]lcommon.Drep{},
		}
		var asked []string
		for _, query := range backend.view(0).asked {
			name := ogmiosQueryName(query)
			if name == "era" || name == "point" {
				continue
			}
			asked = append(asked, name)
			inner := query.(*olocalstatequery.BlockQuery).
				Query.(*olocalstatequery.ShelleyQuery)
			require.Equal(t, era, inner.Era)
			switch q := inner.Query.(type) {
			case *olocalstatequery.ShelleyFilteredDelegationAndRewardAccountsQuery:
				require.ElementsMatch(t, []olocalstatequery.StakeCredential{
					scriptCred, keyCred,
				}, q.Creds.Items())
			case *olocalstatequery.ShelleyStakeDelegDepositsQuery:
				require.ElementsMatch(t, []olocalstatequery.StakeCredential{
					scriptCred, keyCred,
				}, q.Creds.Items())
			case *olocalstatequery.ShelleyFilteredVoteDelegateesQuery:
				require.ElementsMatch(t, []lcommon.Credential{
					{
						CredType:   lcommon.CredentialTypeScriptHash,
						Credential: scriptCred.Bytes,
					},
					{
						CredType:   lcommon.CredentialTypeAddrKeyHash,
						Credential: keyCred.Bytes,
					},
				}, q.Credentials.Items())
			}
		}
		if votes {
			want.DelegateRepresentatives[script] = drep
			require.Equal(t,
				[]string{"delegations", "deposits", "votedelegatees"}, asked)
		} else {
			require.Equal(t, []string{"delegations", "deposits"}, asked)
		}
		require.Equal(t, want, got)
	}
}

func TestOgmiosRewardAccountsNamingNoCredentialAskNothing(t *testing.T) {
	t.Parallel()
	state, backend := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
	})
	got, err := state.RewardAccounts(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, got.Deposits)
	for _, asked := range backend.view(0).asked {
		require.Contains(t, []string{"era", "point"}, ogmiosQueryName(asked))
	}
}

func TestOgmiosRewardAccountsAreUnavailableInByron(t *testing.T) {
	t.Parallel()
	state, _ := acquireTip(t, map[string]any{"era": eras.ByronEraDesc.Id})
	_, err := state.RewardAccounts(t.Context(), nil)
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
}
