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

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// encodeCredentialMap encodes a map keyed by stake credential as the ledger's
// encodeMap does. A Go map would be written in RFC 8949 order, which puts key
// hashes before script hashes, where the ledger walks Credential's Ord order,
// script hashes first; and the ledger writes a map of more than 23 entries
// with an indefinite-length header.
func encodeCredentialMap[V any](
	m map[olocalstatequery.StakeCredential]V,
) (cbor.RawMessage, error) {
	keys := slices.Collect(maps.Keys(m))
	slices.SortFunc(keys, compareLedgerCredential)
	pairs := make([][2][]byte, 0, len(keys))
	for _, key := range keys {
		k, err := cbor.Encode(key)
		if err != nil {
			return nil, err
		}
		v, err := cbor.Encode(m[key])
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, [2][]byte{k, v})
	}
	return encodeLedgerMap(pairs), nil
}

// ledgerCredentialMapReply re-encodes a reply holding one credential-keyed
// map in the ledger's layout.
func ledgerCredentialMapReply[
	M ~map[olocalstatequery.StakeCredential]V,
	V any,
](reply any, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	wrapped, ok := reply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, fmt.Errorf("credential map reply holds %T", reply)
	}
	m, ok := wrapped[0].(M)
	if !ok {
		return nil, fmt.Errorf("credential map reply holds %T", wrapped[0])
	}
	enc, err := encodeCredentialMap(m)
	if err != nil {
		return nil, err
	}
	return []any{enc}, nil
}

// ledgerFilteredDelegationsReply re-encodes a
// GetFilteredDelegationsAndRewardAccounts reply, a pair of credential-keyed
// maps, in the ledger's layout.
func ledgerFilteredDelegationsReply(reply any, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	wrapped, ok := reply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, fmt.Errorf("delegations reply holds %T", reply)
	}
	pair, ok := wrapped[0].([]any)
	if !ok || len(pair) != 2 {
		return nil, fmt.Errorf("delegations reply holds %T", wrapped[0])
	}
	delegations, ok := pair[0].(map[olocalstatequery.StakeCredential]lcommon.Blake2b224)
	if !ok {
		return nil, fmt.Errorf("delegations reply holds %T", pair[0])
	}
	rewards, ok := pair[1].(map[olocalstatequery.StakeCredential]uint64)
	if !ok {
		return nil, fmt.Errorf("rewards reply holds %T", pair[1])
	}
	delegationsEnc, err := encodeCredentialMap(delegations)
	if err != nil {
		return nil, err
	}
	rewardsEnc, err := encodeCredentialMap(rewards)
	if err != nil {
		return nil, err
	}
	return []any{[]any{delegationsEnc, rewardsEnc}}, nil
}

// accountCredentialsAt returns every credential that can hold a registered
// account at at: each one active now and, for a pinned at, each one whose
// account changed after at.Slot, the only ones whose state then can differ
// from now. Callers filter the candidates by their state at at.
func (ls *LedgerState) accountCredentialsAt(
	at QueryPoint,
	txn ledgerdb.Txn,
) ([]models.StakeCredentialRef, error) {
	refs, err := ls.ledgerDB().GetActiveAccountCredentials(txn)
	if err != nil {
		return nil, err
	}
	if !at.pinned() {
		return refs, nil
	}
	ah, ok := ls.accountReader(txn).(AccountAsOfReader)
	if !ok {
		return nil, ls.unavailableAsOf("accounts")
	}
	changed, err := ah.AccountRefsChangedAfter(at.Slot)
	if err != nil {
		return nil, err
	}
	seen := refSet(refs)
	for _, ref := range changed {
		if _, dup := seen[ref.MapKey()]; !dup {
			seen[ref.MapKey()] = struct{}{}
			refs = append(refs, ref)
		}
	}
	return refs, nil
}

func stakeCredentialsOf(
	refs []models.StakeCredentialRef,
) ([]olocalstatequery.StakeCredential, error) {
	out := make([]olocalstatequery.StakeCredential, 0, len(refs))
	for _, ref := range refs {
		hash, err := lcommon.NewBlake2b224Checked(ref.Key)
		if err != nil {
			return nil, fmt.Errorf("stake credential: %w", err)
		}
		out = append(out, olocalstatequery.StakeCredential{
			Tag:   uint64(ref.Tag),
			Bytes: hash,
		})
	}
	return out, nil
}
