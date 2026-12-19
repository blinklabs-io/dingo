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
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func testCredential(first byte, script bool) StakeCredential {
	c := StakeCredential{Script: script}
	c.Hash[0] = first
	return c
}

func credentialHex(c StakeCredential) string {
	return hex.EncodeToString(c.Hash[:])
}

func TestRewardAccountSummariesReadTheCredentials(t *testing.T) {
	t.Parallel()
	key, script := testCredential(2, false), testCredential(1, true)
	stake := bech32Of(t, "stake_test", append([]byte{0xe0}, key.Hash[:]...))
	for params, want := range map[string][]StakeCredential{
		"":   nil,
		`{}`: nil,
		// A key named twice is asked about once, and scripts come first.
		`{"keys":["` + credentialHex(key) + `","` + stake + `"],` +
			`"scripts":["` + credentialHex(script) + `"]}`: {script, key},
	} {
		source := &fakeLedger{}
		s := newLedgerSession(t, source)
		require.NoError(t, s.acquire(t))
		s.requireResult("queryLedgerState/rewardAccountSummaries", params, `[]`)
		require.Equal(
			t, [][]StakeCredential{want}, source.state(0).accAsks, params,
		)
	}
}

func TestRewardAccountSummariesRejectWhatOgmiosCannotRead(t *testing.T) {
	t.Parallel()
	for params, message := range map[string]string{
		`[]`:              "Error in $.params: parsing rewardAccountSummaries failed, expected Object, but encountered Array",
		`{"keys":5}`:      "Error in $.params.keys: parsing [] failed, expected Array, but encountered Number",
		`{"keys":[5]}`:    "Error in $.params: parsing StakingCredential failed, expected String, but encountered Number",
		`{"keys":["ab"]}`: "Error in $.params: " + credentialHelp,
		`{"keys":[null]}`: "Error in $.params: parsing StakingCredential failed, expected String, but encountered Null",
		// Each list is read as a set, strings before numbers, so the bad
		// string is reported though it comes second.
		`{"keys":[5,"ab"]}`: "Error in $.params: " + credentialHelp,
	} {
		source := &fakeLedger{}
		s := newLedgerSession(t, source)
		require.NoError(t, s.acquire(t))
		got := s.call("queryLedgerState/rewardAccountSummaries", params)
		require.Contains(
			t, got, `"message":"Invalid request: `+message+`."`, params,
		)
		require.Empty(t, source.state(0).accAsks, params)
	}
}

func TestRewardAccountSummariesMergeAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	var pool lcommon.Blake2b224
	pool[0] = 0x77
	drepHash := make([]byte, lcommon.Blake2b224Size)
	drepHash[0] = 0x55
	var (
		full       = testCredential(1, false) // pool, rewards and a DRep
		poolOnly   = testCredential(2, false) // pool and rewards
		votesOnly  = testCredential(3, false) // a DRep and rewards, no pool
		idle       = testCredential(4, false) // rewards only
		noAccount  = testCredential(5, false) // a pool but no reward account
		unregister = testCredential(6, false) // no deposit
		scripted   = testCredential(9, true)  // a script, listed first
	)
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	source.state(0).accounts = RewardAccounts{
		StakePools: map[StakeCredential]lcommon.Blake2b224{
			full: pool, poolOnly: pool, noAccount: pool, unregister: pool,
			scripted: pool,
		},
		Rewards: map[StakeCredential]uint64{
			full: 10, poolOnly: 20, votesOnly: 30, idle: 40, unregister: 60,
			scripted: 18446744073709551615,
		},
		Deposits: map[StakeCredential]uint64{
			full: 2, poolOnly: 2, votesOnly: 2, idle: 2, noAccount: 2,
			scripted: 3,
		},
		DelegateRepresentatives: map[StakeCredential]lcommon.Drep{
			full:       {Type: lcommon.DrepTypeAbstain},
			votesOnly:  {Type: lcommon.DrepTypeAddrKeyHash, Credential: drepHash},
			unregister: {Type: lcommon.DrepTypeNoConfidence},
		},
	}
	poolID := lcommon.PoolId(pool).String()
	ada := func(n string) string { return `{"ada":{"lovelace":` + n + `}}` }
	s.requireResult("queryLedgerState/rewardAccountSummaries", "", `[
		{"credential":"`+credentialHex(scripted)+`","from":"script",
		 "stakePool":{"id":"`+poolID+`"},
		 "rewards":`+ada("18446744073709551615")+`,"deposit":`+ada("3")+`},
		{"credential":"`+credentialHex(full)+`","from":"verificationKey",
		 "stakePool":{"id":"`+poolID+`"},
		 "delegateRepresentative":{"type":"abstain"},
		 "rewards":`+ada("10")+`,"deposit":`+ada("2")+`},
		{"credential":"`+credentialHex(poolOnly)+`","from":"verificationKey",
		 "stakePool":{"id":"`+poolID+`"},
		 "rewards":`+ada("20")+`,"deposit":`+ada("2")+`},
		{"credential":"`+credentialHex(votesOnly)+`","from":"verificationKey",
		 "delegateRepresentative":{"type":"registered",
		   "id":"`+hex.EncodeToString(drepHash)+`","from":"verificationKey"},
		 "rewards":`+ada("0")+`,"deposit":`+ada("2")+`}
	]`)
}
