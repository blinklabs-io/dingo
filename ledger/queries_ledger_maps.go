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

package ledger

import (
	"reflect"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// ledgerMapsReply re-encodes each Go map in a reply with the ledger's map
// header rule. It walks the []any nesting of the era result wrapper and the
// GetStakeSnapshots and GetRewardInfoPools result structs. It is only for maps whose keys, pool ids
// and UTxO ids, sort the same by encoded bytes, as deterministic CBOR writes
// them, as by the ledger's Ord; credential-keyed maps need
// encodeCredentialMap.
func ledgerMapsReply(reply any, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	return ledgerMapsValue(reply)
}

func ledgerMapsValue(value any) (any, error) {
	switch v := value.(type) {
	case []any:
		ret := make([]any, len(v))
		for i, item := range v {
			conv, err := ledgerMapsValue(item)
			if err != nil {
				return nil, err
			}
			ret[i] = conv
		}
		return ret, nil
	case olocalstatequery.RewardInfoPoolsResult:
		// The result type writes its own one-element era wrapper.
		pools, err := ledgerMapsValue(v.Pools)
		if err != nil {
			return nil, err
		}
		return []any{[]any{v.Params, pools}}, nil
	case olocalstatequery.StakeSnapshotsResult:
		pools, err := ledgerMapsValue(v.PoolSnapshots)
		if err != nil {
			return nil, err
		}
		return []any{
			pools, v.TotalStakeMark, v.TotalStakeSet, v.TotalStakeGo,
		}, nil
	}
	if value == nil || reflect.TypeOf(value).Kind() != reflect.Map {
		return value, nil
	}
	enc, err := cbor.Encode(value)
	if err != nil {
		return nil, err
	}
	return cbor.RawMessage(ledgerMapHeader(enc)), nil
}

// ledgerMapHeader rewrites the head of enc, a definite-length CBOR map, to
// the ledger's rule: a map of more than 23 entries is indefinite-length.
// Anything else, including a nil map encoded as null, is returned unchanged.
func ledgerMapHeader(enc []byte) []byte {
	if len(enc) == 0 || enc[0]>>5 != 5 {
		return enc
	}
	var headLen int
	switch enc[0] & 0x1f {
	case 24:
		headLen = 2
	case 25:
		headLen = 3
	case 26:
		headLen = 5
	case 27:
		headLen = 9
	default:
		// Up to 23 entries, or already indefinite.
		return enc
	}
	if len(enc) < headLen {
		return enc
	}
	// Deterministic CBOR writes the shortest head, so a count argument
	// after the head byte means at least 24 entries.
	ret := make([]byte, 0, len(enc)-headLen+2)
	ret = append(ret, 0xbf)
	ret = append(ret, enc[headLen:]...)
	return append(ret, 0xff)
}

// hasLedgerIndefiniteAssets reports whether the ledger writes txOut's
// multi-asset value with an indefinite-length map: more than 23 policies, or
// more than 23 assets under one policy.
func hasLedgerIndefiniteAssets(txOut ledger.TransactionOutput) bool {
	assets := txOut.Assets()
	if assets == nil {
		return false
	}
	if assets.PolicyCount() > ledgerLengthThreshold {
		return true
	}
	counts := make(map[ledger.Blake2b224]int, assets.PolicyCount())
	found := false
	assets.RangeUnordered(func(
		policy ledger.Blake2b224,
		_ []byte,
		_ ledger.MultiAssetTypeOutput,
	) bool {
		counts[policy]++
		found = counts[policy] > ledgerLengthThreshold
		return !found
	})
	return found
}
