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
	"fmt"
	"maps"
	"slices"

	"github.com/blinklabs-io/gouroboros/cbor"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// encodeDRepStateMap encodes Map (Credential DRepRole) DRepState as the
// ledger does. A Go map would be written in RFC 8949 order, which puts key
// hashes before script hashes, where the ledger walks Credential's Ord
// order, script hashes first; and the ledger writes a map or set of more
// than 23 entries with an indefinite-length header. Each DRepState is
// [expiry, [] | [anchor], deposit, delegators], the delegators a tag-258 set
// in Credential's Ord order.
func encodeDRepStateMap(
	states olocalstatequery.DRepStateResult,
) (cbor.RawMessage, error) {
	keys := slices.Collect(maps.Keys(states))
	slices.SortFunc(keys, compareLedgerCredential)
	pairs := make([][2][]byte, 0, len(keys))
	for _, key := range keys {
		state := states[key]
		k, err := cbor.Encode(key)
		if err != nil {
			return nil, err
		}
		anchor := []any{}
		if state.Anchor != nil {
			anchor = []any{*state.Anchor}
		}
		head, err := cbor.Encode([]any{state.Expiry, anchor, state.Deposit})
		if err != nil {
			return nil, fmt.Errorf("encode DRep state: %w", err)
		}
		delegators := slices.Clone(state.Delegators)
		slices.SortFunc(delegators, compareLedgerCredential)
		items := make([][]byte, 0, len(delegators))
		for _, cred := range delegators {
			enc, err := cbor.Encode(cred)
			if err != nil {
				return nil, fmt.Errorf("encode DRep delegator: %w", err)
			}
			items = append(items, enc)
		}
		// The three leading fields are rewritten as the first three of a
		// four-element array.
		value := append([]byte{0x84}, head[1:]...)
		value = append(value, encodeLedgerSet(items)...)
		pairs = append(pairs, [2][]byte{k, value})
	}
	return encodeLedgerMap(pairs), nil
}

// ledgerDRepStateReply re-encodes a GetDRepState reply in the ledger's
// layout.
func ledgerDRepStateReply(reply any, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	states, err := drepStateFromReply(reply)
	if err != nil {
		return nil, err
	}
	enc, err := encodeDRepStateMap(states)
	if err != nil {
		return nil, err
	}
	return []any{enc}, nil
}
