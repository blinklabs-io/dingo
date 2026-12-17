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
	"math"
	"math/big"
	"strings"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func poolHash(b byte) lcommon.Blake2b224 {
	var hash lcommon.Blake2b224
	hash[0] = b
	return hash
}

func TestStakePoolsReadsTheSelectionAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	a, b := poolHash(1), poolHash(2)
	for _, params := range []string{
		``,
		`{}`,
		`{"includeStake":true}`,
		`{"stakePools":[]}`,
		`{"stakePools":[{"id":"` + poolID(a) + `"},` +
			`{"id":"` + hex.EncodeToString(b[:]) + `"}],"includeStake":false}`,
		// Ogmios takes bech32 under any prefix.
		`{"stakePools":[{"id":"` + bech32Of(t, "other", a[:]) + `"}]}`,
	} {
		reply := s.call("queryLedgerState/stakePools", params)
		require.NotContains(t, reply, `"error"`, params)
	}
	require.Equal(t, []StakePoolsRequest{
		{},
		{},
		{IncludeStake: true},
		{Filter: true, IDs: []lcommon.Blake2b224{}},
		{Filter: true, IDs: []lcommon.Blake2b224{a, b}},
		{Filter: true, IDs: []lcommon.Blake2b224{a}},
	}, source.state(0).poolRequests)
}

func TestStakePoolsRejectsWhatItCannotRead(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	short := strings.Repeat("ab", 27)
	// Each message is what Ogmios v7.0.0 answered for the same params. An id
	// that is not bech32 reports why it is not base16 either.
	for params, message := range map[string]string{
		`[]`: "Error in $.params: parsing SomeQuery failed, expected " +
			"Object, but encountered Array",
		`{"includeStake":"yes"}`: "Error in $.params.includeStake: " +
			"expected Bool, but encountered String",
		`{"stakePools":{"id":"x"}}`: "Error in $.params.stakePools: " +
			"parsing [] failed, expected Array, but encountered Object",
		`{"stakePools":["` + poolID(poolHash(1)) + `"]}`: "Error in " +
			"$.params: parsing StakePoolId failed, expected Object, but " +
			"encountered String",
		`{"stakePools":[{}]}`: `Error in $.params: key \"id\" not found`,
		`{"stakePools":[{"id":5}]}`: "Error in $.params.id: parsing Text " +
			"failed, expected String, but encountered Number",
		`{"stakePools":[{"id":null}]}`: "Error in $.params.id: parsing " +
			"Text failed, expected String, but encountered Null",
		`{"stakePools":[{"id":"` + short + `"}]}`: "Error in $.params: " +
			"couldn't decode stake pool id in neither bech32 nor base16",
		`{"stakePools":[{"id":"` + bech32Of(t, "pool", make([]byte, 29)) +
			`"}]}`: "Error in $.params: invalid character at offset: 0",
		`{"stakePools":[{"id":"abc"}]}`: "Error in $.params: invalid " +
			"bytestring size",
		`{"stakePools":[{"id":"abaz"}]}`: "Error in $.params: invalid " +
			"character at offset: 3",
		`{"includeStake":"x","stakePools":[{}]}`: "Error in " +
			"$.params.includeStake: expected Bool, but encountered String",
		// Ogmios orders the entries as a set before decoding them, so of
		// several bad entries it reports the first in that order.
		`{"stakePools":[{"id":"zz"},{}]}`: `Error in $.params: key ` +
			`\"id\" not found`,
		`{"stakePools":[5,{}]}`: `Error in $.params: key \"id\" not found`,
		`{"stakePools":[{"id":"zz"},{"id":"abc"},{"id":"abaz"}]}`: "Error " +
			"in $.params: invalid character at offset: 3",
		`{"stakePools":[true,"x",2]}`: "Error in $.params: parsing " +
			"StakePoolId failed, expected Object, but encountered String",
	} {
		reply := s.call("queryLedgerState/stakePools", params)
		require.Contains(t, reply, `"code":-32600`, params)
		require.Contains(
			t, reply, `"message":"Invalid request: `+message+`."`, params,
		)
	}
	require.Empty(t, source.state(0).poolRequests, "nothing reached the ledger")
}

func TestStakePoolsAreWrittenAsOgmiosWritesThem(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	registered, unregistered, unstaked := poolHash(1), poolHash(2), poolHash(3)
	owner := poolHash(9)
	port := uint32(3001)
	host := "relay.example"
	stake, zero := uint64(1_000_000), uint64(0)
	params := StakePoolParameters{
		VRF:           lcommon.Blake2b256{0xaa},
		Pledge:        500,
		Cost:          340000000,
		Margin:        big.NewRat(1, 50),
		RewardAccount: "stake_test1uqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqgjzzxk",
		Owners:        []lcommon.Blake2b224{owner, owner},
		Relays: []lcommon.PoolRelay{{
			Type: lcommon.PoolRelayTypeSingleHostName, Port: &port,
			Hostname: &host,
		}},
		Metadata: &StakePoolMetadata{
			URL: "https://example.com/pool.json", Hash: []byte{0xde, 0xad},
		},
	}
	bare := params
	bare.Metadata = nil
	source.state(0).pools = []StakePool{
		{ID: registered, Parameters: &params, Stake: &stake},
		{ID: unregistered, Stake: &zero},
		{ID: unstaked, Parameters: &bare},
	}
	terms := `"vrfVerificationKeyHash":"` + params.VRF.String() + `",` +
		`"pledge":{"ada":{"lovelace":500}},` +
		`"cost":{"ada":{"lovelace":340000000}},"margin":"1/50",` +
		`"rewardAccount":"` + params.RewardAccount + `",` +
		`"owners":["` + owner.String() + `"],` +
		`"relays":[{"type":"hostname","hostname":"relay.example","port":3001}]`
	s.requireResult(
		"queryLedgerState/stakePools", "",
		`{"`+poolID(registered)+`":{"id":"`+poolID(registered)+`",`+terms+`,`+
			`"metadata":{"url":"https://example.com/pool.json","hash":"dead"},`+
			`"stake":{"ada":{"lovelace":1000000}}},`+
			`"`+poolID(unregistered)+`":{"id":"`+poolID(unregistered)+`",`+
			`"stake":{"ada":{"lovelace":0}}},`+
			`"`+poolID(unstaked)+`":{"id":"`+poolID(unstaked)+`",`+terms+`}}`,
	)
}

func TestStakePoolsPerformancesAreWrittenAsOgmiosWritesThem(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	a, b := poolHash(1), poolHash(2)
	source.state(0).performances = StakePoolsPerformances{
		DesiredNumberOfStakePools: 500,
		PledgeInfluence:           big.NewRat(3, 10),
		TotalRewards:              7,
		TotalStake:                math.MaxUint64,
		Pools: []StakePoolPerformance{
			{
				ID: a, Stake: math.MaxUint64, OwnerStake: 3, Pledge: 4,
				Cost: 5, Margin: big.NewRat(1, 1), ApproximatePerformance: 1,
			},
			{
				ID: b, Stake: 2, OwnerStake: 0, Pledge: 0, Cost: 6,
				Margin: big.NewRat(0, 1), ApproximatePerformance: 0.05,
			},
		},
	}
	// The active stake is the pools' sum, past what one Word64 holds, and
	// performance is a Double as Haskell shows it.
	s.requireResult(
		"queryLedgerState/stakePoolsPerformances", "",
		`{"desiredNumberOfStakePools":500,"stakePoolPledgeInfluence":"3/10",`+
			`"totalRewardsInEpoch":{"ada":{"lovelace":7}},`+
			`"activeStakeInEpoch":{"ada":{"lovelace":18446744073709551617}},`+
			`"totalStakeInEpoch":{"ada":{"lovelace":18446744073709551615}},`+
			`"stakePools":{`+
			`"`+poolID(a)+`":{"id":"`+poolID(a)+`",`+
			`"stake":{"ada":{"lovelace":18446744073709551615}},`+
			`"ownerStake":{"ada":{"lovelace":3}},"approximatePerformance":1.0,`+
			`"parameters":{"cost":{"ada":{"lovelace":5}},"margin":"1/1",`+
			`"pledge":{"ada":{"lovelace":4}}}},`+
			`"`+poolID(b)+`":{"id":"`+poolID(b)+`",`+
			`"stake":{"ada":{"lovelace":2}},`+
			`"ownerStake":{"ada":{"lovelace":0}},"approximatePerformance":5.0e-2,`+
			`"parameters":{"cost":{"ada":{"lovelace":6}},"margin":"0/1",`+
			`"pledge":{"ada":{"lovelace":0}}}}}}`,
	)
}

func TestOperationalCertificatesAreKeyedByPoolID(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	a := poolHash(1)
	source.state(0).opcerts = map[lcommon.Blake2b224]uint64{
		a: math.MaxUint64,
	}
	s.requireResult(
		"queryLedgerState/operationalCertificates", "",
		`{"`+poolID(a)+`":18446744073709551615}`,
	)
}

func TestCompareJSONNumberOrdersByValue(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		a, b string
		want int
	}{
		{"1", "2", -1},
		{"2", "1.5", 1},
		{"0.10", "1e-1", 0},
		{"-0", "0", 0},
		{"-1", "0", -1},
		{"-2", "-1.5", -1},
		{"1e400", "9e399", 1},
		{"100", "1E2", 0},
		{"1e100000000", "2", 1},
		{"-1e100000000", "-2", -1},
		{"1e-100000000", "0", 1},
	} {
		require.Equal(t, tc.want, compareJSONNumber(tc.a, tc.b), "%s vs %s", tc.a, tc.b)
		require.Equal(t, -tc.want, compareJSONNumber(tc.b, tc.a), "%s vs %s", tc.b, tc.a)
	}
}

// Entries are ordered by every value they hold, numbers by value whatever
// their exponent: here the entry holding 2 comes before the one holding
// 1e10000000, so its id is the one reported.
func TestStakePoolsFilterOrdersNumbersByValue(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	got := s.call(
		"queryLedgerState/stakePools",
		`{"stakePools":[{"a":1e10000000,"id":"abc"},{"a":2,"id":"zz"}]}`,
	)
	require.Contains(t, got, `"message":"Invalid request: Error in $.params: `+
		`invalid character at offset: 0."`)
}
