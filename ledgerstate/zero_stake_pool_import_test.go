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

package ledgerstate

import (
	"bytes"
	"encoding/hex"
	"maps"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// The UTxO-HD stake snapshot lists only credentials with nonzero stake and
// keeps each pool's delegator count on its record. A pool whose delegators
// all hold nothing is still in the ledger's pool distribution, which keeps
// every pool with a delegator, so the imported snapshot carries it at zero;
// a pool nobody delegates to stays out.
func TestAggregatePoolStakeKeepsPoolWithOnlyUnstakedDelegators(t *testing.T) {
	t.Parallel()

	record := func(numDelegators uint64) []any {
		return []any{
			uint64(0),
			&cbor.Rat{Rat: big.NewRat(0, 1)},
			[]any{},
			uint64(0),
			bytes.Repeat([]byte{0x5a}, 32),
			uint64(1),
			uint64(2),
			&cbor.Rat{Rat: big.NewRat(1, 100)},
			numDelegators,
			[]any{uint64(0), bytes.Repeat([]byte{0x5b}, 28)},
		}
	}
	unstaked := bytes.Repeat([]byte{0x01}, 28)
	undelegated := bytes.Repeat([]byte{0x02}, 28)
	pools := map[string]*ParsedPool{}
	for key, value := range map[string][]any{
		string(unstaked):    record(3),
		string(undelegated): record(0),
	} {
		parsed, err := parsePoolParamsMap(
			encodeCredentialMapEntry(t, []byte(key), value),
		)
		require.NoError(t, err)
		maps.Copy(pools, parsed)
	}
	require.NotNil(t, pools[hex.EncodeToString(unstaked)].NumDelegators)
	require.Equal(t, uint64(3), *pools[hex.EncodeToString(unstaked)].NumDelegators)

	rows := AggregatePoolStake(&ParsedSnapShot{
		Stake:       map[string]uint64{},
		Delegations: map[string][]byte{},
		PoolParams:  pools,
	}, 9, "mark", 99)
	require.Len(t, rows, 1)
	require.Equal(t, unstaked, rows[0].PoolKeyHash)
	require.Equal(t, uint64(0), uint64(rows[0].TotalStake))
	require.Equal(t, uint64(3), rows[0].DelegatorCount)
	require.Equal(t, bytes.Repeat([]byte{0x5a}, 32), rows[0].VrfKeyHash)
}

// A pool with delegators on both sides of zero has only its staked ones in
// the UTxO-HD snapshot's credentials; its record's delegator count still
// covers all of them.
func TestAggregatePoolStakeCountsUnstakedDelegatorsOfStakedPool(t *testing.T) {
	t.Parallel()

	poolKey := bytes.Repeat([]byte{0x06}, 28)
	poolHex := hex.EncodeToString(poolKey)
	staked := hex.EncodeToString(bytes.Repeat([]byte{0x07}, 28))
	numDelegators := uint64(4)
	rows := AggregatePoolStake(&ParsedSnapShot{
		Stake:       map[string]uint64{staked: 5_000_000},
		Delegations: map[string][]byte{staked: poolKey},
		PoolParams: map[string]*ParsedPool{
			poolHex: {PoolKeyHash: poolKey, NumDelegators: &numDelegators},
		},
	}, 9, "mark", 99)
	require.Len(t, rows, 1)
	require.Equal(t, uint64(5_000_000), uint64(rows[0].TotalStake))
	require.Equal(t, uint64(4), rows[0].DelegatorCount)
}

// NewEpochState.pool-distr holds every pool with a delegator, those at zero
// stake included; the imported active distribution keeps them.
func TestActivePoolDistributionSnapshotsKeepsZeroStakePool(t *testing.T) {
	t.Parallel()

	zero := bytes.Repeat([]byte{0x03}, 28)
	staked := bytes.Repeat([]byte{0x04}, 28)
	rows := ActivePoolDistributionSnapshots([]ParsedActivePoolStake{
		{PoolKeyHash: zero, StakeNumerator: 0, StakeDenominator: 1_000},
		{PoolKeyHash: staked, StakeNumerator: 10, StakeDenominator: 1_000},
	}, 7, 70)
	require.Len(t, rows, 2)
	require.Equal(t, zero, rows[0].PoolKeyHash)
	require.Equal(t, uint64(0), uint64(rows[0].TotalStake))
	require.Equal(t, uint64(1_000), uint64(rows[0].StakeDenominator))
	require.Equal(t, staked, rows[1].PoolKeyHash)
}
