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
	"math/big"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestRewardsProvenanceIsWrittenAsOgmiosWritesIt(t *testing.T) {
	t.Parallel()
	var pool lcommon.Blake2b224
	pool[0] = 0x44
	key, script := testCredential(2, false), testCredential(1, true)
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	source.state(0).provenance = RewardsProvenance{
		TotalStake:   10_000,
		ActiveStake:  1_000,
		Fees:         7,
		Incentives:   1_000_000,
		TreasuryTax:  0,
		TotalRewards: 1_000_007,
		Efficiency:   big.NewRat(10, 4),
		StakePools: []PoolRewardsProvenance{{
			ID:            pool,
			RelativeStake: big.NewRat(1_000, 10_000),
			BlocksMade:    10,
			TotalRewards:  83_332,
			LeaderReward:  46_283,
			Delegators: []Delegator{
				{Credential: key, Stake: 500},
				{Credential: script, Stake: 500},
			},
		}},
	}
	ada := func(n string) string { return `{"ada":{"lovelace":` + n + `}}` }
	s.requireResult("queryLedgerState/rewardsProvenance", "", `{
		"totalStake":`+ada("10000")+`,"activeStake":`+ada("1000")+`,
		"fees":`+ada("7")+`,"incentives":`+ada("1000000")+`,
		"treasuryTax":`+ada("0")+`,"totalRewards":`+ada("1000007")+`,
		"efficiency":"5/2",
		"stakePools":{"`+lcommon.PoolId(pool).String()+`":{
			"relativeStake":"1/10","blocksMade":10,
			"totalRewards":`+ada("83332")+`,"leaderReward":`+ada("46283")+`,
			"delegators":[
				{"credential":"`+credentialHex(script)+`","from":"script",
				 "stake":`+ada("500")+`},
				{"credential":"`+credentialHex(key)+`","from":"verificationKey",
				 "stake":`+ada("500")+`}
			]}}
	}`)
	got := s.call("queryLedgerState/rewardsProvenance", `{"x":1}`)
	require.Contains(t, got, `"message":"Invalid request: Error in $.params: empty."`)
}
