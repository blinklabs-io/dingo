// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rewards

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateSnapshotCredentialTracking(t *testing.T) {
	t.Parallel()
	shared := testCredential(0, 7)
	other := testCredential(0, 8)
	delegatorPool := func(
		id byte,
		reward Credential,
		rewardEligible bool,
		delegator Credential,
		delegatorEligible bool,
	) Pool {
		return Pool{
			ID:                    testPoolID(id),
			RewardAccount:         reward,
			RewardAccountEligible: rewardEligible,
			DelegatedStake:        1,
			Delegators: []Delegator{
				{
					Credential: delegator,
					Stake:      1,
					Eligible:   delegatorEligible,
				},
			},
		}
	}
	tests := []struct {
		name    string
		pools   []Pool
		wantErr string
	}{
		{
			name: "reward account sharing a delegator credential is valid",
			pools: []Pool{
				delegatorPool(1, other, true, shared, true),
				delegatorPool(2, shared, true, other, true),
			},
		},
		{
			name: "eligibility conflict across pools",
			pools: []Pool{
				delegatorPool(1, other, true, shared, true),
				delegatorPool(2, shared, false, testCredential(0, 9), true),
			},
			wantErr: "conflicting reward eligibility",
		},
		{
			name: "duplicate delegator survives a reward account update",
			pools: []Pool{
				delegatorPool(1, other, true, shared, true),
				delegatorPool(2, shared, true, testCredential(0, 9), true),
				delegatorPool(3, testCredential(0, 10), true, shared, true),
			},
			wantErr: "duplicate delegator",
		},
		{
			name: "reward account alone is not a delegator",
			pools: []Pool{
				delegatorPool(1, shared, true, other, true),
				delegatorPool(2, testCredential(0, 10), true, shared, true),
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateSnapshot(Snapshot{
				TotalActiveStake: uint64(len(tc.pools)),
				Pools:            tc.pools,
			})
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrInvalidParameters)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// A small pool followed by a pool with many delegators must still be checked
// against the credentials recorded for the earlier pool.
func TestValidateSnapshotCredentialTrackingAcrossLargePool(t *testing.T) {
	t.Parallel()
	const largeDelegators = 64
	for _, tc := range []struct {
		name    string
		flip    bool
		wantErr string
	}{
		{
			name:    "duplicate delegator in later large pool",
			wantErr: "duplicate delegator",
		},
		{
			name:    "conflicting eligibility in later large pool",
			flip:    true,
			wantErr: "conflicting reward eligibility",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			large := genChunkedPool(
				rand.New(rand.NewSource(1)),
				2,
				largeDelegators,
			)
			require.Len(t, large.Delegators, largeDelegators)
			repeated := large.Delegators[1]
			eligible := repeated.Eligible
			if tc.flip {
				eligible = !eligible
			}
			small := Pool{
				ID:            testPoolID(1),
				RewardAccount: testCredential(0, 200),
				// Reward account eligibility must not collide with any
				// generated credential.
				RewardAccountEligible: true,
				DelegatedStake:        1,
				Delegators: []Delegator{{
					Credential: repeated.Credential,
					Stake:      1,
					Eligible:   eligible,
				}},
			}
			err := validateSnapshot(Snapshot{
				TotalActiveStake: large.DelegatedStake + 1,
				Pools:            []Pool{small, large},
			})
			require.ErrorIs(t, err, ErrInvalidParameters)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
