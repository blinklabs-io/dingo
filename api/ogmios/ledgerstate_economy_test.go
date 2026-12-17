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
	"context"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strings"
	"testing"

	"github.com/btcsuite/btcd/btcutil/bech32"
	"github.com/stretchr/testify/require"
)

func bech32Of(t *testing.T, hrp string, payload []byte) string {
	t.Helper()
	data, err := bech32.ConvertBits(payload, 8, 5, true)
	require.NoError(t, err)
	text, err := bech32.Encode(hrp, data)
	require.NoError(t, err)
	return text
}

func shelleyParameters() ProtocolParameters {
	return ProtocolParameters{
		MinFeeCoefficient:             44,
		MinFeeConstant:                NewLovelace(155381),
		MinUtxoDepositConstant:        NewLovelace(1000000),
		MaxBlockBodySize:              65536,
		MaxBlockHeaderSize:            1100,
		MaxTransactionSize:            16384,
		StakeCredentialDeposit:        NewLovelace(2000000),
		StakePoolDeposit:              NewLovelace(500000000),
		StakePoolRetirementEpochBound: 18,
		StakePoolPledgeInfluence:      NewRatio(big.NewRat(1, 3)),
		MinStakePoolCost:              NewLovelace(340000000),
		DesiredNumberOfStakePools:     150,
		MonetaryExpansion:             NewRatio(big.NewRat(3, 1000)),
		TreasuryExpansion:             NewRatio(big.NewRat(1, 5)),
		Version:                       ProtocolVersion{Major: 2, Minor: 0},
	}
}

// A state is asked from the point the client acquired, for every method.
func TestEconomyQueriesAnswerFromTheAcquiredState(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 99, ID: hashB}}
	s := newLedgerSession(t, source)
	s.requireResult(
		"acquireLedgerState",
		`{"point":{"slot":7,"id":"`+hashA+`"}}`,
		`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
	)
	source.state(0).pparams = shelleyParameters()
	source.state(0).pots = TreasuryAndReserves{
		Treasury: big.NewInt(1), Reserves: big.NewInt(2),
	}
	for _, method := range []string{
		"queryLedgerState/protocolParameters",
		"queryLedgerState/treasuryAndReserves",
		"queryLedgerState/nonces",
		"queryLedgerState/liveStakeDistribution",
		"queryLedgerState/projectedRewards",
	} {
		require.NotContains(t, s.call(method, ""), `"error"`, method)
	}
	require.Len(t, source.states, 1, "no query reopened the tip")
	require.Zero(t, source.state(0).closes())
}

func TestTreasuryAndReservesAreExact(t *testing.T) {
	t.Parallel()
	huge, ok := new(big.Int).SetString("45000000000000000", 10)
	require.True(t, ok)
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	// Both pots are signed, and a figure past 2^53 must not pass through a
	// float.
	require.NoError(t, s.acquire(t))
	source.state(0).pots = TreasuryAndReserves{
		Treasury: huge,
		Reserves: big.NewInt(-3),
	}
	s.requireResult(
		"queryLedgerState/treasuryAndReserves", "",
		`{"treasury":{"ada":{"lovelace":45000000000000000}},`+
			`"reserves":{"ada":{"lovelace":-3}}}`,
	)
}

func (s monitorSession) acquire(t *testing.T) error {
	t.Helper()
	s.requireResult(
		"acquireLedgerState",
		`{"point":{"slot":7,"id":"`+hashA+`"}}`,
		`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
	)
	return nil
}

func TestNoncesAreReportedAsTheyAre(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	source.state(0).nonces = Nonces{
		Epoch:                 hashA,
		Candidate:             hashB,
		Evolving:              "neutral",
		LastEpochLastAncestor: hashA,
	}
	s.requireResult(
		"queryLedgerState/nonces", "",
		`{"epochNonce":"`+hashA+`","candidateNonce":"`+hashB+`",`+
			`"evolvingNonce":"neutral","lastEpochLastAncestor":"`+hashA+`"}`,
	)
}

func TestLiveStakeDistributionKeepsTheExactFraction(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	huge, _ := new(big.Int).SetString("64666784451745", 10)
	den, _ := new(big.Int).SetString("32381463809418351", 10)
	source.state(0).stake = []PoolStake{{
		PoolID: "pool1qqqqqdk4zhsjuxxd8jyvwncf5eucfskz0xjjj64fdmlgj735lr9",
		Stake:  new(big.Rat).SetFrac(huge, den),
		VRF:    hashA,
	}}
	s.requireResult(
		"queryLedgerState/liveStakeDistribution", "",
		`{"pool1qqqqqdk4zhsjuxxd8jyvwncf5eucfskz0xjjj64fdmlgj735lr9":`+
			`{"stake":"64666784451745/32381463809418351","vrf":"`+hashA+`"}}`,
	)
}

func TestProtocolParametersOmitWhatTheEraLacks(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	source.state(0).pparams = shelleyParameters()
	s.requireResult(
		"queryLedgerState/protocolParameters", "",
		`{"minFeeCoefficient":44,"minFeeConstant":{"ada":{"lovelace":155381}},`+
			`"minUtxoDepositCoefficient":0,`+
			`"minUtxoDepositConstant":{"ada":{"lovelace":1000000}},`+
			`"maxBlockBodySize":{"bytes":65536},`+
			`"maxBlockHeaderSize":{"bytes":1100},`+
			`"maxTransactionSize":{"bytes":16384},`+
			`"stakeCredentialDeposit":{"ada":{"lovelace":2000000}},`+
			`"stakePoolDeposit":{"ada":{"lovelace":500000000}},`+
			`"stakePoolRetirementEpochBound":18,`+
			`"stakePoolPledgeInfluence":"1/3",`+
			`"minStakePoolCost":{"ada":{"lovelace":340000000}},`+
			`"desiredNumberOfStakePools":150,`+
			`"monetaryExpansion":"3/1000","treasuryExpansion":"1/5",`+
			`"version":{"major":2,"minor":0}}`,
	)
}

func TestEconomyQueryFailuresAreMapped(t *testing.T) {
	t.Parallel()
	for _, method := range []string{
		"queryLedgerState/protocolParameters",
		"queryLedgerState/treasuryAndReserves",
		"queryLedgerState/nonces",
		"queryLedgerState/liveStakeDistribution",
		"queryLedgerState/projectedRewards",
	} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			source := &fakeLedger{}
			s := newLedgerSession(t, source)
			require.NoError(t, s.acquire(t))
			source.state(0).failed = ErrLedgerUnavailableInEra
			s.requireError(
				method,
				"",
				`{"code":2002,"message":"Query unavailable in the current era."}`,
			)
			source.state(0).failed = ErrLedgerStateExpired
			require.Contains(t, s.call(method, ""), `"code":2003`)
			source.state(0).failed = context.DeadlineExceeded
			require.Contains(t, s.call(method, ""), `"code":-32603`)
		})
	}
}

func TestEconomyQueriesTakeNoParams(t *testing.T) {
	t.Parallel()
	s := newLedgerSession(t, &fakeLedger{})
	for _, method := range []string{
		"queryLedgerState/protocolParameters",
		"queryLedgerState/treasuryAndReserves",
		"queryLedgerState/nonces",
		"queryLedgerState/liveStakeDistribution",
	} {
		require.Contains(
			t, s.call(method, `{"x":1}`), "Error in $.params: empty", method,
		)
	}
}

func TestProjectedRewardsParams(t *testing.T) {
	t.Parallel()
	keyHash := make([]byte, 28)
	scriptHash := make([]byte, 28)
	for i := range keyHash {
		keyHash[i] = byte(i + 1)
		scriptHash[i] = byte(0xa0 + i)
	}
	keyAddress := bech32Of(t, "stake", append([]byte{0xe1}, keyHash...))
	scriptAddress := bech32Of(
		t,
		"stake_test",
		append([]byte{0xf0}, scriptHash...),
	)
	var key, script [28]byte
	copy(key[:], keyHash)
	copy(script[:], scriptHash)

	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	state := source.state(0)
	state.rewards = []ProjectedReward{
		{Key: "1000000", Pools: map[string]uint64{"pool1a": 688}},
		{
			Key:   hex.EncodeToString(keyHash),
			Pools: map[string]uint64{"pool1a": 0, "pool1b": 103181546},
		},
	}
	params, err := json.Marshal(map[string]any{
		"stake": []any{
			map[string]any{"ada": map[string]any{"lovelace": 1000000}},
			map[string]any{
				"ada": map[string]any{"lovelace": uint64(18446744073709551615)},
			},
		},
		"keys": []string{
			hex.EncodeToString(keyHash),
			bech32Of(t, "stake_vkh", keyHash),
			keyAddress,
		},
		"scripts": []string{
			hex.EncodeToString(scriptHash),
			bech32Of(t, "script", scriptHash),
			scriptAddress,
		},
	})
	require.NoError(t, err)
	s.requireResult(
		"queryLedgerState/projectedRewards", string(params),
		`{"1000000":{"pool1a":{"ada":{"lovelace":688}}},`+
			`"`+hex.EncodeToString(keyHash)+`":{`+
			`"pool1a":{"ada":{"lovelace":0}},`+
			`"pool1b":{"ada":{"lovelace":103181546}}}}`,
	)
	require.Equal(t, []ProjectedRewardsRequest{{
		Stake: []uint64{1000000, 18446744073709551615},
		Credentials: []StakeCredential{
			{Script: true, Hash: script},
			{Script: true, Hash: script},
			{Script: true, Hash: script},
			{Hash: key}, {Hash: key}, {Hash: key},
		},
	}}, state.requests)
}

func TestProjectedRewardsAcceptsNoParams(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	s.requireResult("queryLedgerState/projectedRewards", "", `{}`)
	s.requireResult("queryLedgerState/projectedRewards", `{}`, `{}`)
	require.Equal(
		t, []ProjectedRewardsRequest{{}, {}}, source.state(0).requests,
	)
}

// Ogmios reads the fields it knows and ignores the rest.
func TestProjectedRewardsIgnoresUnknownFields(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	s.requireResult("queryLedgerState/projectedRewards", `{"other":[]}`, `{}`)
}

func TestProjectedRewardsFailuresAreWordedAsOgmiosWordsThem(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	help := "Unable to decode credential. It must be either a base16-encoded " +
		"stake key hash, stake script hash or a bech32-encoded stake " +
		"address, stake key hash or script hash with one of the following " +
		"respective prefixes: stake, stake_vkh or script."
	for params, message := range map[string]string{
		`{"keys":["abcd"]}`:     "Error in $.params: " + help,
		`{"keys":["nonsense"]}`: "Error in $.params: " + help,
		`{"keys":[5,"ab"]}`:     "Error in $.params: " + help,
		`[]`: "Error in $.params: parsing projectedRewards failed, " +
			"expected Object, but encountered Array.",
		`"x"`: "Error in $.params: parsing projectedRewards failed, " +
			"expected Object, but encountered String.",
		`{"stake":1}`: "Error in $.params.stake: parsing [] failed, " +
			"expected Array, but encountered Number.",
		`{"stake":[1]}`: "Error in $.params: parsing Lovelace failed, " +
			"expected Object, but encountered Number.",
		`{"stake":[{"ada":{"lovelace":-1}}]}`: "Error in $.params.lovelace: " +
			"parsing Word64 failed, value is either floating or will cause " +
			"over or underflow -1.0.",
		`{"stake":[{"ada":{"lovelace":"5"}}]}`: "Error in $.params.lovelace: " +
			"parsing Word64 failed, expected Number, but encountered String.",
		`{"stake":[{"ada":{"lovelace":null}}]}`: "Error in $.params.lovelace: " +
			"parsing Word64 failed, expected Number, but encountered Null.",
	} {
		reply := s.call("queryLedgerState/projectedRewards", params)
		var decoded struct {
			Error struct{ Message string }
		}
		require.NoError(t, json.Unmarshal([]byte(reply), &decoded))
		require.Equal(
			t, "Invalid request: "+message, decoded.Error.Message, params,
		)
	}
}

func TestProjectedRewardsRejectsWhatItCannotRead(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	long := strings.Repeat("ab", 29)
	for name, params := range map[string]string{
		"stake not array":  `{"stake":1}`,
		"stake not ada":    `{"stake":[1]}`,
		"negative stake":   `{"stake":[{"ada":{"lovelace":-1}}]}`,
		"stake too big":    `{"stake":[{"ada":{"lovelace":18446744073709551616}}]}`,
		"fractional":       `{"stake":[{"ada":{"lovelace":1.5}}]}`,
		"null stake":       `{"stake":[{"ada":{"lovelace":null}}]}`,
		"quoted stake":     `{"stake":[{"ada":{"lovelace":"5"}}]}`,
		"short hash":       `{"keys":["abcd"]}`,
		"long hash":        `{"keys":["` + long + `"]}`,
		"not a credential": `{"keys":["nonsense"]}`,
		"wrong prefix": `{"keys":["` +
			bech32Of(t, "addr", make([]byte, 28)) + `"]}`,
		"keys not array": `{"keys":"abcd"}`,
	} {
		reply := s.call("queryLedgerState/projectedRewards", params)
		require.Contains(t, reply, `"error"`, name)
		require.Contains(t, reply, `"code":-32600`, name)
	}
	require.Empty(t, source.state(0).requests, "nothing reached the ledger")
}

// Ogmios reads lovelace as a Word64 from any JSON number with an integral
// value, so a decimal point or exponent that leaves no fraction is accepted.
func TestProjectedRewardsAcceptsIntegralNumberForms(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	for _, literal := range []string{"5", "5.0", "5e0", "0.5e1", "50e-1"} {
		reply := s.call(
			"queryLedgerState/projectedRewards",
			`{"stake":[{"ada":{"lovelace":`+literal+`}}]}`,
		)
		require.NotContains(t, reply, `"error"`, literal)
	}
	requests := source.state(0).requests
	require.Len(t, requests, 5)
	for _, request := range requests {
		require.Equal(t, []uint64{5}, request.Stake)
	}
}
