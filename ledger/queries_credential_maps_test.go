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
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// The ledger's queryAccountsDeposits answers an empty credential set with
// every registered account, and only those.
func TestQueryShelleyStakeDelegDepositsEmptySetReturnsAll(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	first := stakeCred28(0x81)
	second := stakeCred28(0x85)
	deregistered := stakeCred28(0x86)
	seedStakeCertAt(t, db, first, true, 100, 2_000_000)
	seedStakeCertAt(t, db, second, true, 110, 3_000_000)
	seedStakeCertAt(t, db, deregistered, true, 120, 2_000_000)
	seedStakeCertAt(t, db, deregistered, false, 130, 2_000_000)
	ls := &LedgerState{db: db}
	fxAttachLedgerDB(t, ls)

	result, err := ls.queryShelleyStakeDelegDeposits(
		context.Background(), nil, QueryPoint{}, nil,
	)
	require.NoError(t, err)
	require.Equal(t, []any{olocalstatequery.StakeDelegDepositsResult{
		stakeQueryCred(first):  2_000_000,
		stakeQueryCred(second): 3_000_000,
	}}, result)
}

// The ledger's queryDRepDelegatees answers an empty credential set with every
// account that has a vote delegation.
func TestQueryShelleyFilteredVoteDelegateesEmptySetReturnsAll(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	delegated := stakeCred28(0x91)
	abstaining := stakeCred28(0x92)
	undelegated := stakeCred28(0x93)
	retired := stakeCred28(0x94)
	drepKey := stakeCred28(0x95)
	for _, account := range []*models.Account{
		{StakingKey: delegated, Drep: drepKey, Active: true},
		{
			StakingKey:    abstaining,
			CredentialTag: 1,
			DrepType:      models.DrepTypeAlwaysAbstain,
			Active:        true,
		},
		{StakingKey: undelegated, Active: true},
		{StakingKey: retired, Drep: drepKey},
	} {
		require.NoError(t, seedCreateAccount(
			t, db, context.Background(), nil, account,
		))
	}
	ls := &LedgerState{db: db}
	fxAttachLedgerDB(t, ls)

	result, err := ls.queryShelleyFilteredVoteDelegatees(
		context.Background(), nil, QueryPoint{}, nil,
	)
	require.NoError(t, err)
	require.Equal(t, []any{olocalstatequery.FilteredVoteDelegateesResult{
		{Tag: 0, Bytes: lcommon.NewBlake2b224(delegated)}: {
			Type:       lcommon.DrepTypeAddrKeyHash,
			Credential: drepKey,
		},
		{Tag: 1, Bytes: lcommon.NewBlake2b224(abstaining)}: {
			Type: lcommon.DrepTypeAbstain,
		},
	}}, result)
}

// The credential-keyed maps of tags 10, 22 and 28 follow the ledger's
// encodeMap: script hashes before key hashes, each kind by hash, and an
// indefinite-length header above 23 entries.
func TestCredentialMapRepliesUseLedgerEncoding(t *testing.T) {
	t.Parallel()

	cred := func(tag uint64, b byte) olocalstatequery.StakeCredential {
		return olocalstatequery.StakeCredential{
			Tag:   tag,
			Bytes: lcommon.NewBlake2b224(bytes.Repeat([]byte{b}, 28)),
		}
	}
	credHex := func(tag uint64, b byte) string {
		return fmt.Sprintf("82%02x581c", tag) +
			strings.Repeat(fmt.Sprintf("%02x", b), 28)
	}

	small := olocalstatequery.StakeDelegDepositsResult{
		cred(0, 0x01): 1,
		cred(1, 0x02): 2,
	}
	reply, err := ledgerCredentialMapReply[olocalstatequery.StakeDelegDepositsResult](
		[]any{small}, nil,
	)
	require.NoError(t, err)
	enc, err := cbor.Encode(reply)
	require.NoError(t, err)
	require.Equal(t,
		"81a2"+credHex(1, 0x02)+"02"+credHex(0, 0x01)+"01",
		hex.EncodeToString(enc),
	)

	// 23 entries, the most the ledger writes with a definite header.
	boundary := olocalstatequery.StakeDelegDepositsResult{}
	want := "81b7"
	for i := range 23 {
		boundary[cred(0, byte(0x20+i))] = uint64(i)
		want += credHex(0, byte(0x20+i)) + fmt.Sprintf("%02x", i)
	}
	reply, err = ledgerCredentialMapReply[olocalstatequery.StakeDelegDepositsResult](
		[]any{boundary}, nil,
	)
	require.NoError(t, err)
	enc, err = cbor.Encode(reply)
	require.NoError(t, err)
	require.Equal(t, want, hex.EncodeToString(enc))

	// 24 entries, 12 of each kind, inserted key hashes first.
	large := olocalstatequery.StakeDelegDepositsResult{}
	want = "81bf"
	for i := range 12 {
		large[cred(0, byte(0x40+i))] = uint64(i)
	}
	for i := range 12 {
		large[cred(1, byte(0x10+i))] = uint64(i)
		want += credHex(1, byte(0x10+i)) + fmt.Sprintf("%02x", i)
	}
	for i := range 12 {
		want += credHex(0, byte(0x40+i)) + fmt.Sprintf("%02x", i)
	}
	want += "ff"
	reply, err = ledgerCredentialMapReply[olocalstatequery.StakeDelegDepositsResult](
		[]any{large}, nil,
	)
	require.NoError(t, err)
	enc, err = cbor.Encode(reply)
	require.NoError(t, err)
	require.Equal(t, want, hex.EncodeToString(enc))

	delegatees := olocalstatequery.FilteredVoteDelegateesResult{
		cred(0, 0x01): {Type: lcommon.DrepTypeNoConfidence},
		cred(1, 0x02): {Type: lcommon.DrepTypeAbstain},
	}
	reply, err = ledgerCredentialMapReply[olocalstatequery.FilteredVoteDelegateesResult](
		[]any{delegatees}, nil,
	)
	require.NoError(t, err)
	enc, err = cbor.Encode(reply)
	require.NoError(t, err)
	require.Equal(t,
		"81a2"+credHex(1, 0x02)+"8102"+credHex(0, 0x01)+"8103",
		hex.EncodeToString(enc),
	)

	pool := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x77}, 28))
	reply, err = ledgerFilteredDelegationsReply([]any{[]any{
		map[olocalstatequery.StakeCredential]lcommon.Blake2b224{
			cred(0, 0x01): pool,
			cred(1, 0x02): pool,
		},
		map[olocalstatequery.StakeCredential]uint64{
			cred(0, 0x01): 1,
			cred(1, 0x02): 2,
		},
	}}, nil)
	require.NoError(t, err)
	enc, err = cbor.Encode(reply)
	require.NoError(t, err)
	poolHex := "581c" + strings.Repeat("77", 28)
	require.Equal(t,
		"8182"+
			"a2"+credHex(1, 0x02)+poolHex+credHex(0, 0x01)+poolHex+
			"a2"+credHex(1, 0x02)+"02"+credHex(0, 0x01)+"01",
		hex.EncodeToString(enc),
	)
}
