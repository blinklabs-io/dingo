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
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strings"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/btcsuite/btcd/btcutil/bech32"
)

// StakePoolsRequest selects the stake pools queryLedgerState/stakePools
// lists.
type StakePoolsRequest struct {
	// Filter says the request named its pools in IDs; without it every
	// registered pool is listed. A filter naming no pool is still a filter.
	// IDs are sorted by hash and hold each pool once.
	Filter bool
	IDs    []lcommon.Blake2b224
	// IncludeStake asks for each pool's stake as well, which only Conway and
	// later eras answer.
	IncludeStake bool
}

// StakePool is one pool's registration and, when asked, its stake.
type StakePool struct {
	ID lcommon.Blake2b224
	// Parameters is nil for a pool that holds stake with no registration.
	Parameters *StakePoolParameters
	// Stake is the pool's stake in lovelace, nil unless it was asked for.
	Stake *uint64
}

// StakePoolParameters are the terms a pool registered.
type StakePoolParameters struct {
	VRF    lcommon.Blake2b256
	Pledge uint64
	Cost   uint64
	Margin *big.Rat
	// RewardAccount is the bech32 stake address rewards are paid to.
	RewardAccount string
	Owners        []lcommon.Blake2b224
	Relays        []lcommon.PoolRelay
	Metadata      *StakePoolMetadata
}

// StakePoolMetadata is where a pool's metadata lives and its hash.
type StakePoolMetadata struct {
	URL  string
	Hash []byte
}

// StakePoolsPerformances are the inputs to the reward calculation for every
// pool in the epoch.
type StakePoolsPerformances struct {
	DesiredNumberOfStakePools uint16
	PledgeInfluence           *big.Rat
	// TotalRewards is the epoch's reward pot in lovelace.
	TotalRewards uint64
	// TotalStake is the circulating supply in lovelace.
	TotalStake uint64
	Pools      []StakePoolPerformance
}

// StakePoolPerformance is one pool's share of the reward calculation.
type StakePoolPerformance struct {
	ID         lcommon.Blake2b224
	Stake      uint64
	OwnerStake uint64
	Pledge     uint64
	Cost       uint64
	Margin     *big.Rat
	// ApproximatePerformance is the pool's blocks against those expected of
	// it.
	ApproximatePerformance float64
}

func (l *ledgerState) stakePools(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	request, fault := decodeStakePoolsParams(raw)
	if fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		pools, err := state.StakePools(ctx, request)
		if err != nil {
			return nil, err
		}
		encoded := make(map[string]any, len(pools))
		for _, pool := range pools {
			entry := map[string]any{}
			if pool.Parameters != nil {
				entry, err = encodeStakePoolParameters(*pool.Parameters)
				if err != nil {
					return nil, fmt.Errorf(
						"stake pool %s: %w", poolID(pool.ID), err,
					)
				}
			}
			entry["id"] = poolID(pool.ID)
			if pool.Stake != nil {
				entry["stake"] = lovelaceUint(*pool.Stake)
			}
			encoded[poolID(pool.ID)] = entry
		}
		return encoded, nil
	})
}

// decodeStakePoolsParams reads the optional pool filter and stake flag. The
// params object is optional too, and absent it lists every pool.
func decodeStakePoolsParams(
	raw json.RawMessage,
) (StakePoolsRequest, *rpcError) {
	var request StakePoolsRequest
	if len(raw) == 0 || string(raw) == "null" {
		return request, nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return request, paramsRejected(
			"Error in $.params: parsing SomeQuery failed, expected Object, " +
				"but encountered " + jsonKind(raw),
		)
	}
	if value, ok := params["includeStake"]; ok && string(value) != "null" {
		if json.Unmarshal(value, &request.IncludeStake) != nil {
			return request, paramsRejected(
				"Error in $.params.includeStake: expected Bool, but " +
					"encountered " + jsonKind(value),
			)
		}
	}
	value, ok := params["stakePools"]
	if !ok || string(value) == "null" {
		return request, nil
	}
	var items []json.RawMessage
	if json.Unmarshal(value, &items) != nil {
		return request, paramsRejected(
			"Error in $.params.stakePools: parsing [] failed, expected " +
				"Array, but encountered " + jsonKind(value),
		)
	}
	request.Filter = true
	request.IDs = make([]lcommon.Blake2b224, 0, len(items))
	// Ogmios reads the list into a set of JSON values and decodes that set
	// without descending into it: a failure names $.params rather than a
	// place in the list, and of several bad entries the first in Aeson's
	// Value order is the one reported.
	items = sortJSONSet(items)
	for _, item := range items {
		var object map[string]json.RawMessage
		if json.Unmarshal(item, &object) != nil || object == nil {
			return request, paramsRejected(
				"Error in $.params: parsing StakePoolId failed, expected " +
					"Object, but encountered " + jsonKind(item),
			)
		}
		field, ok := object["id"]
		if !ok {
			return request, paramsRejected(
				`Error in $.params: key "id" not found`,
			)
		}
		var text string
		if jsonKind(field) != "String" || json.Unmarshal(field, &text) != nil {
			return request, paramsRejected(
				"Error in $.params.id: parsing Text failed, expected " +
					"String, but encountered " + jsonKind(field),
			)
		}
		id, failure := decodePoolID(text)
		if failure != "" {
			return request, paramsRejected("Error in $.params: " + failure)
		}
		request.IDs = append(request.IDs, id)
	}
	slices.SortFunc(request.IDs, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	request.IDs = slices.Compact(request.IDs)
	return request, nil
}

// sortJSONSet returns the list in the order Ogmios reads it into a set of
// JSON values: by Aeson's derived Ord on Value, which puts objects, arrays,
// strings, numbers, booleans and null in that order; objects by their
// ascending key-value pairs, arrays element by element, strings by code point
// and numbers by value. Each member is decoded once, not on every comparison.
func sortJSONSet(items []json.RawMessage) []json.RawMessage {
	type member struct {
		raw   json.RawMessage
		value any
	}
	members := make([]member, 0, len(items))
	for _, item := range items {
		members = append(members, member{raw: item, value: decodeJSONValue(item)})
	}
	slices.SortStableFunc(members, func(a, b member) int {
		return compareJSONValue(a.value, b.value)
	})
	sorted := make([]json.RawMessage, 0, len(members))
	for _, m := range members {
		sorted = append(sorted, m.raw)
	}
	return sorted
}

func decodeJSONValue(raw json.RawMessage) any {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	_ = decoder.Decode(&value)
	return value
}

func jsonRank(value any) int {
	switch value.(type) {
	case map[string]any:
		return 0
	case []any:
		return 1
	case string:
		return 2
	case json.Number:
		return 3
	case bool:
		return 4
	default:
		return 5
	}
}

func compareJSONValue(a, b any) int {
	if c := cmp.Compare(jsonRank(a), jsonRank(b)); c != 0 {
		return c
	}
	switch a := a.(type) {
	case map[string]any:
		b := b.(map[string]any)
		aKeys := slices.Sorted(maps.Keys(a))
		bKeys := slices.Sorted(maps.Keys(b))
		for i := range min(len(aKeys), len(bKeys)) {
			if c := strings.Compare(aKeys[i], bKeys[i]); c != 0 {
				return c
			}
			if c := compareJSONValue(a[aKeys[i]], b[bKeys[i]]); c != 0 {
				return c
			}
		}
		return cmp.Compare(len(aKeys), len(bKeys))
	case []any:
		b := b.([]any)
		for i, x := range a {
			if i == len(b) {
				return 1
			}
			if c := compareJSONValue(x, b[i]); c != 0 {
				return c
			}
		}
		return cmp.Compare(len(a), len(b))
	case string:
		return strings.Compare(a, b.(string))
	case json.Number:
		return compareJSONNumber(string(a), string(b.(json.Number)))
	case bool:
		bb := b.(bool)
		switch {
		case a == bb:
			return 0
		case !a:
			return -1
		default:
			return 1
		}
	default:
		return 0
	}
}

// compareJSONNumber orders two JSON number tokens by value, as Aeson orders
// its Scientific numbers, from their notation alone: a huge exponent costs
// only its length. Exponents beyond decimalParts' bound compare as the bound.
func compareJSONNumber(a, b string) int {
	sign := func(negative bool, digits string) int {
		switch {
		case digits == "":
			return 0
		case negative:
			return -1
		default:
			return 1
		}
	}
	xNeg, xDigits, xScale := decimalParts(a)
	yNeg, yDigits, yScale := decimalParts(b)
	xSign, ySign := sign(xNeg, xDigits), sign(yNeg, yDigits)
	if c := cmp.Compare(xSign, ySign); c != 0 || xSign == 0 {
		return c
	}
	// The magnitude is where the leading digit sits: the digit count plus the
	// scale. Equal magnitudes compare digit by digit.
	c := cmp.Compare(len(xDigits)+xScale, len(yDigits)+yScale)
	if c == 0 {
		c = strings.Compare(xDigits, yDigits)
	}
	return c * xSign
}

// decodePoolID reads a pool id as Ogmios does: bech32 under any prefix, then
// base16, holding a 28-byte hash either way. When neither reads, Ogmios
// reports the base16 attempt, so the failure is the base16 decoder's: the
// length is checked before the characters.
func decodePoolID(text string) (lcommon.Blake2b224, string) {
	var id lcommon.Blake2b224
	if _, data, err := bech32.DecodeNoLimit(text); err == nil {
		payload, err := bech32.ConvertBits(data, 5, 8, false)
		if err == nil && len(payload) == len(id) {
			copy(id[:], payload)
			return id, ""
		}
	}
	if len(text)%2 != 0 {
		return id, "invalid bytestring size"
	}
	payload, err := hex.DecodeString(text)
	if invalid, ok := errors.AsType[hex.InvalidByteError](err); ok {
		return id, fmt.Sprintf(
			"invalid character at offset: %d",
			strings.IndexByte(text, byte(invalid)),
		)
	}
	if err != nil || len(payload) != len(id) {
		return id, "couldn't decode stake pool id in neither bech32 nor base16"
	}
	copy(id[:], payload)
	return id, ""
}

func encodeStakePoolParameters(
	params StakePoolParameters,
) (map[string]any, error) {
	margin, err := ratString(params.Margin)
	if err != nil {
		return nil, fmt.Errorf("margin: %w", err)
	}
	relays := make([]any, 0, len(params.Relays))
	for _, relay := range params.Relays {
		encoded, err := encodeRelay(relay)
		if err != nil {
			return nil, err
		}
		relays = append(relays, encoded)
	}
	ret := map[string]any{
		"vrfVerificationKeyHash": params.VRF.String(),
		"pledge":                 lovelaceUint(params.Pledge),
		"cost":                   lovelaceUint(params.Cost),
		"margin":                 margin,
		"rewardAccount":          params.RewardAccount,
		"owners":                 sortedHashes(params.Owners),
		"relays":                 relays,
	}
	if params.Metadata != nil {
		ret["metadata"] = map[string]any{
			"url":  params.Metadata.URL,
			"hash": hex.EncodeToString(params.Metadata.Hash),
		}
	}
	return ret, nil
}

func (l *ledgerState) stakePoolsPerformances(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "stakePoolsPerformances"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		performances, err := state.StakePoolsPerformances(ctx)
		if err != nil {
			return nil, err
		}
		influence, err := ratString(performances.PledgeInfluence)
		if err != nil {
			return nil, fmt.Errorf("pledge influence: %w", err)
		}
		// Ogmios sums the pools' stake for the active stake, which can pass
		// what one Word64 holds.
		active := new(big.Int)
		pools := make(map[string]any, len(performances.Pools))
		for _, pool := range performances.Pools {
			margin, err := ratString(pool.Margin)
			if err != nil {
				return nil, fmt.Errorf(
					"stake pool %s margin: %w", poolID(pool.ID), err,
				)
			}
			active.Add(active, new(big.Int).SetUint64(pool.Stake))
			pools[poolID(pool.ID)] = map[string]any{
				"id":         poolID(pool.ID),
				"stake":      lovelaceUint(pool.Stake),
				"ownerStake": lovelaceUint(pool.OwnerStake),
				"approximatePerformance": haskellDouble{
					new(big.Rat).SetFloat64(pool.ApproximatePerformance),
				},
				"parameters": map[string]any{
					"cost":   lovelaceUint(pool.Cost),
					"margin": margin,
					"pledge": lovelaceUint(pool.Pledge),
				},
			}
		}
		return map[string]any{
			"desiredNumberOfStakePools": performances.DesiredNumberOfStakePools,
			"stakePoolPledgeInfluence":  influence,
			"totalRewardsInEpoch": lovelaceUint(
				performances.TotalRewards,
			),
			"activeStakeInEpoch": lovelace(active),
			"totalStakeInEpoch":  lovelaceUint(performances.TotalStake),
			"stakePools":         pools,
		}, nil
	})
}

func (l *ledgerState) operationalCertificates(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "operationalCertificates"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		counters, err := state.OperationalCertificates(ctx)
		if err != nil {
			return nil, err
		}
		encoded := make(map[string]any, len(counters))
		for pool, counter := range counters {
			encoded[poolID(pool)] = counter
		}
		return encoded, nil
	})
}
