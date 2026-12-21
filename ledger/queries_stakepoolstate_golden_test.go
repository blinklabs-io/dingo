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
	"encoding/hex"
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// stakePoolStateConwayGolden is the ledger's golden file for the
// GetStakePoolState reply in Conway, byte for byte, from cardano-ledger at
// commit 9df9f98cce86c5f2195142b2c02dd9b39dd9dc7c:
// libs/cardano-ledger-api/golden/conway/cbor/queryStakePoolState.cbor.
//
// It is a three-element array of replies: no pools, two pools with their
// delegators, and the same two pools without delegators. The node's
// single-element era result wrapper is not part of the file; the tests add it.
const stakePoolStateConwayGolden = "" +
	"83a0a2581c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb" +
	"068e5820c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e62" +
	"1dd87b4cf61b000000174876e8001a0a21fe80d81e82010a8200581c0d6a577e" +
	"9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06d9010281581c0d6a" +
	"577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06838400190bb8" +
	"447f00000150b80d01200000000000000000010000008301190bb97172656c61" +
	"792e6578616d706c652e636f6d82027172656c61792e6578616d706c652e636f" +
	"6d826e636f6e73656e7375732e706f6f6c427b7d1a1dcd650002d90102828201" +
	"581c92bf8969a49623af689a49861adf7639b25fd663c95733f147f44e718200" +
	"581c6d8143487c22dc58eceb5b53f9876e008f052212542d25a0ae8b859b18fa" +
	"89581c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb0658" +
	"20c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b" +
	"4c1b00000022ecb25c001a0a21fe80d81e82010a581de00d6a577e9441ad8ed9" +
	"663931906e4d43ece8f82c712b1d0235affb06d9010281581c0d6a577e9441ad" +
	"8ed9663931906e4d43ece8f82c712b1d0235affb06838400190bb8447f000001" +
	"50b80d01200000000000000000010000008301190bb97172656c61792e657861" +
	"6d706c652e636f6d82027172656c61792e6578616d706c652e636f6d826e636f" +
	"6e73656e7375732e706f6f6c427b7d581cb77908a84072eb9151782d64504f0f" +
	"6975b7143d49514eaeb0991d008e5820e07a156ccb70a41eef8339001bd6a0e0" +
	"f773e0ee33ce94fb9222df1874d6fdddf61b0000000ba43b74001a0a21fe80d8" +
	"1e820118648200581c3113f778bfe62098fb783f7defac9b1f5f5d054e267005" +
	"f630b85acbd9010281581c3113f778bfe62098fb783f7defac9b1f5f5d054e26" +
	"7005f630b85acb80f61a1dcd650003d90102838201581c0fb2c57096165367d4" +
	"9491db222d5fc66d38f59be2c1cb467f002ac28200581c1a7d5e232ad01edfcd" +
	"4d8d651b616364c11cdc041bb5b92a4a01575e8200581c1cd2b7f71d400aaabd" +
	"4f85803ae5ff6f77c1a978586fda00e174216cf6f6a2581c0d6a577e9441ad8e" +
	"d9663931906e4d43ece8f82c712b1d0235affb068e5820c5e21ab1c9f6022d81" +
	"c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4cf61b000000174876e8" +
	"001a0a21fe80d81e82010a8200581c0d6a577e9441ad8ed9663931906e4d43ec" +
	"e8f82c712b1d0235affb06d9010281581c0d6a577e9441ad8ed9663931906e4d" +
	"43ece8f82c712b1d0235affb06838400190bb8447f00000150b80d0120000000" +
	"0000000000010000008301190bb97172656c61792e6578616d706c652e636f6d" +
	"82027172656c61792e6578616d706c652e636f6d826e636f6e73656e7375732e" +
	"706f6f6c427b7d1a1dcd650002f618fa89581c0d6a577e9441ad8ed966393190" +
	"6e4d43ece8f82c712b1d0235affb065820c5e21ab1c9f6022d81c3b25e3436cb" +
	"7f1df77f9652ae3e1310c28e621dd87b4c1b00000022ecb25c001a0a21fe80d8" +
	"1e82010a581de00d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235" +
	"affb06d9010281581c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d" +
	"0235affb06838400190bb8447f00000150b80d01200000000000000000010000" +
	"008301190bb97172656c61792e6578616d706c652e636f6d82027172656c6179" +
	"2e6578616d706c652e636f6d826e636f6e73656e7375732e706f6f6c427b7d58" +
	"1cb77908a84072eb9151782d64504f0f6975b7143d49514eaeb0991d008e5820" +
	"e07a156ccb70a41eef8339001bd6a0e0f773e0ee33ce94fb9222df1874d6fddd" +
	"f61b0000000ba43b74001a0a21fe80d81e820118648200581c3113f778bfe620" +
	"98fb783f7defac9b1f5f5d054e267005f630b85acbd9010281581c3113f778bf" +
	"e62098fb783f7defac9b1f5f5d054e267005f630b85acb80f61a1dcd650003f6" +
	"f6f6"

// stakePoolStateDijkstraGolden is the ledger's golden file for the
// GetStakePoolState reply in Dijkstra, byte for byte, from cardano-ledger at
// commit ed10865b1bc997f32425eb693607b41c8286731d:
// libs/cardano-ledger-api/golden/dijkstra/cbor/queryStakePoolState.cbor.
//
// It has the shape of the Conway file, with a BLS key on the first pool and in
// its pending registration. The state holds the verification key alone; the
// pending registration holds the key and its possession proof.
const stakePoolStateDijkstraGolden = "" +
	"83a0a2581c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb" +
	"068e5820c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e62" +
	"1dd87b4c8258c0057565542eaa01ef2b910bf0eaba4d98a1e5b8b79cc425db08" +
	"f8780732d0ea9bc85fc6175f272b2344bb27bc572ebf14022e52689dcedfccf4" +
	"4a00e5bd1aa59db44517217d6b0f21b372169ee761938c28914ddcb9663de54d" +
	"b288e760a8e14f0f465dc9f94edd3ea43442840e4ef6aeb51d1f77e8e5c5a0fa" +
	"dfb46f186f4644899c7cbefd6ead2b138b030b2914b748051cbab5d38fceb8be" +
	"a84973ac08d1db5436f177dbcb11d9b7bbb39b6dc32047472f573c64be1d28fd" +
	"848716c2844f8818c81b000000174876e8001a0a21fe80d81e82010a8200581c" +
	"0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06d9010281" +
	"581c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb068384" +
	"00190bb8447f00000150b80d01200000000000000000010000008301190bb971" +
	"72656c61792e6578616d706c652e636f6d82027172656c61792e6578616d706c" +
	"652e636f6d826e636f6e73656e7375732e706f6f6c427b7d1a1dcd650002d901" +
	"02828201581c92bf8969a49623af689a49861adf7639b25fd663c95733f147f4" +
	"4e718200581c6d8143487c22dc58eceb5b53f9876e008f052212542d25a0ae8b" +
	"859b18fa8a581c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235" +
	"affb065820c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e" +
	"621dd87b4c8258c0057565542eaa01ef2b910bf0eaba4d98a1e5b8b79cc425db" +
	"08f8780732d0ea9bc85fc6175f272b2344bb27bc572ebf14022e52689dcedfcc" +
	"f44a00e5bd1aa59db44517217d6b0f21b372169ee761938c28914ddcb9663de5" +
	"4db288e760a8e14f0f465dc9f94edd3ea43442840e4ef6aeb51d1f77e8e5c5a0" +
	"fadfb46f186f4644899c7cbefd6ead2b138b030b2914b748051cbab5d38fceb8" +
	"bea84973ac08d1db5436f177dbcb11d9b7bbb39b6dc32047472f573c64be1d28" +
	"fd848716c2844f8858601408288be1abfd4c34ce9d275b4cc1520aa600158faa" +
	"4791a74ff474a79223b359193aec1bb3fb2a1aadb3b054842aac178d6bea5566" +
	"506ae281c270b7a512a9d15c4681c7e21510f06c75007e7d63fefb1f2e27debd" +
	"63c27795a4cc45727b021b00000022ecb25c001a0a21fe80d81e82010a581de0" +
	"0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06d9010281" +
	"581c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb068384" +
	"00190bb8447f00000150b80d01200000000000000000010000008301190bb971" +
	"72656c61792e6578616d706c652e636f6d82027172656c61792e6578616d706c" +
	"652e636f6d826e636f6e73656e7375732e706f6f6c427b7d581cb77908a84072" +
	"eb9151782d64504f0f6975b7143d49514eaeb0991d008e5820e07a156ccb70a4" +
	"1eef8339001bd6a0e0f773e0ee33ce94fb9222df1874d6fdddf61b0000000ba4" +
	"3b74001a0a21fe80d81e820118648200581c3113f778bfe62098fb783f7defac" +
	"9b1f5f5d054e267005f630b85acbd9010281581c3113f778bfe62098fb783f7d" +
	"efac9b1f5f5d054e267005f630b85acb80f61a1dcd650003d90102838201581c" +
	"0fb2c57096165367d49491db222d5fc66d38f59be2c1cb467f002ac28200581c" +
	"1a7d5e232ad01edfcd4d8d651b616364c11cdc041bb5b92a4a01575e8200581c" +
	"1cd2b7f71d400aaabd4f85803ae5ff6f77c1a978586fda00e174216cf6f6a258" +
	"1c0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb068e5820" +
	"c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c" +
	"8258c0057565542eaa01ef2b910bf0eaba4d98a1e5b8b79cc425db08f8780732" +
	"d0ea9bc85fc6175f272b2344bb27bc572ebf14022e52689dcedfccf44a00e5bd" +
	"1aa59db44517217d6b0f21b372169ee761938c28914ddcb9663de54db288e760" +
	"a8e14f0f465dc9f94edd3ea43442840e4ef6aeb51d1f77e8e5c5a0fadfb46f18" +
	"6f4644899c7cbefd6ead2b138b030b2914b748051cbab5d38fceb8bea84973ac" +
	"08d1db5436f177dbcb11d9b7bbb39b6dc32047472f573c64be1d28fd848716c2" +
	"844f8818c81b000000174876e8001a0a21fe80d81e82010a8200581c0d6a577e" +
	"9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06d9010281581c0d6a" +
	"577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06838400190bb8" +
	"447f00000150b80d01200000000000000000010000008301190bb97172656c61" +
	"792e6578616d706c652e636f6d82027172656c61792e6578616d706c652e636f" +
	"6d826e636f6e73656e7375732e706f6f6c427b7d1a1dcd650002f618fa8a581c" +
	"0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb065820c5e2" +
	"1ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c8258" +
	"c0057565542eaa01ef2b910bf0eaba4d98a1e5b8b79cc425db08f8780732d0ea" +
	"9bc85fc6175f272b2344bb27bc572ebf14022e52689dcedfccf44a00e5bd1aa5" +
	"9db44517217d6b0f21b372169ee761938c28914ddcb9663de54db288e760a8e1" +
	"4f0f465dc9f94edd3ea43442840e4ef6aeb51d1f77e8e5c5a0fadfb46f186f46" +
	"44899c7cbefd6ead2b138b030b2914b748051cbab5d38fceb8bea84973ac08d1" +
	"db5436f177dbcb11d9b7bbb39b6dc32047472f573c64be1d28fd848716c2844f" +
	"8858601408288be1abfd4c34ce9d275b4cc1520aa600158faa4791a74ff474a7" +
	"9223b359193aec1bb3fb2a1aadb3b054842aac178d6bea5566506ae281c270b7" +
	"a512a9d15c4681c7e21510f06c75007e7d63fefb1f2e27debd63c27795a4cc45" +
	"727b021b00000022ecb25c001a0a21fe80d81e82010a581de00d6a577e9441ad" +
	"8ed9663931906e4d43ece8f82c712b1d0235affb06d9010281581c0d6a577e94" +
	"41ad8ed9663931906e4d43ece8f82c712b1d0235affb06838400190bb8447f00" +
	"000150b80d01200000000000000000010000008301190bb97172656c61792e65" +
	"78616d706c652e636f6d82027172656c61792e6578616d706c652e636f6d826e" +
	"636f6e73656e7375732e706f6f6c427b7d581cb77908a84072eb9151782d6450" +
	"4f0f6975b7143d49514eaeb0991d008e5820e07a156ccb70a41eef8339001bd6" +
	"a0e0f773e0ee33ce94fb9222df1874d6fdddf61b0000000ba43b74001a0a21fe" +
	"80d81e820118648200581c3113f778bfe62098fb783f7defac9b1f5f5d054e26" +
	"7005f630b85acbd9010281581c3113f778bfe62098fb783f7defac9b1f5f5d05" +
	"4e267005f630b85acb80f61a1dcd650003f6f6f6"

func goldenBytes(t *testing.T, golden string) []byte {
	t.Helper()
	out, err := hex.DecodeString(strings.ReplaceAll(golden, " ", ""))
	require.NoError(t, err)
	return out
}

// ledgerGoldenReplies splits a ledger golden file into its replies, each in
// the single-element era result wrapper the node puts around the reply.
func ledgerGoldenReplies(t *testing.T, golden string) [][]byte {
	t.Helper()
	var maps []cbor.RawMessage
	_, err := cbor.Decode(goldenBytes(t, golden), &maps)
	require.NoError(t, err)
	replies := make([][]byte, 0, len(maps))
	for _, m := range maps {
		replies = append(replies, append([]byte{0x81}, m...))
	}
	return replies
}

func goldenRelays(relays []lcommon.PoolRelay) []models.PoolRegistrationRelay {
	out := make([]models.PoolRegistrationRelay, 0, len(relays))
	for _, relay := range relays {
		kind := relay.Type
		row := models.PoolRegistrationRelay{
			Type: &kind,
			Ipv4: relay.Ipv4,
			Ipv6: relay.Ipv6,
		}
		if relay.Port != nil {
			row.Port = uint(*relay.Port)
		}
		if relay.Hostname != nil {
			row.Hostname = *relay.Hostname
		}
		out = append(out, row)
	}
	return out
}

func goldenOwners(set cbor.SetType[lcommon.Blake2b224]) []models.PoolRegistrationOwner {
	var out []models.PoolRegistrationOwner
	for _, owner := range set.Items() {
		out = append(out, models.PoolRegistrationOwner{
			KeyHash: bytes.Clone(owner[:]),
		})
	}
	return out
}

func goldenMetadata(m *lcommon.PoolMetadata) (string, []byte) {
	if m == nil {
		return "", nil
	}
	return m.Url, bytes.Clone(m.Hash)
}

// seedGoldenStakePoolState writes the registrations, delegations and
// retirements that make a node answer with the ledger's own reply for the
// pools of result: the first registration is the entry, a pending one the
// future parameters.
func seedGoldenStakePoolState(
	t *testing.T,
	ls *LedgerState,
	result olocalstatequery.StakePoolStateResult,
) {
	t.Helper()
	for poolId, entry := range result.Results {
		pool := poolId[:]
		url, hash := goldenMetadata(entry.Metadata)
		reg := &models.PoolRegistration{
			PoolKeyHash:                bytes.Clone(pool),
			VrfKeyHash:                 bytes.Clone(entry.Vrf[:]),
			RewardAccount:              bytes.Clone(entry.AccountId.Credential[:]),
			RewardAccountCredentialTag: uint8(entry.AccountId.CredType), // #nosec G115
			Pledge:                     dbtypes.Uint64(entry.Pledge),
			Cost:                       dbtypes.Uint64(entry.Cost),
			Margin:                     &dbtypes.Rat{Rat: new(big.Rat).Set(entry.Margin.Rat)},
			MetadataUrl:                url,
			MetadataHash:               hash,
			Owners:                     goldenOwners(entry.Owners),
			Relays:                     goldenRelays(entry.Relays),
			DepositAmount:              dbtypes.Uint64(entry.Deposit),
			AddedSlot:                  5,
		}
		if entry.BlsKey != nil {
			// The state carries the key without its possession proof, which
			// the registration row needs; the golden's pending registration
			// carries the same key with its proof.
			future := entry.FutureStakePoolParams
			require.NotNil(t, future, "the golden's pending registration")
			require.NotNil(t, future.BlsKey, "its BLS key")
			require.Equal(
				t,
				future.BlsKey.PublicKey,
				entry.BlsKey.Key,
				"the pending registration has the state's BLS key",
			)
			registeredIn := entry.BlsKey.RegisteredIn
			reg.LeiosKeyPublic = bytes.Clone(entry.BlsKey.Key)
			reg.LeiosKeyPossessionProof = bytes.Clone(
				future.BlsKey.PossessionProof,
			)
			reg.LeiosKeyRegistrationEpoch = &registeredIn
		}
		importGoldenRegistration(t, ls, reg)
		if future := entry.FutureStakePoolParams; future != nil {
			url, hash := goldenMetadata(future.Metadata)
			// The account address is the header byte and the credential;
			// bit 4 of the header marks a script credential.
			next := &models.PoolRegistration{
				PoolKeyHash:                bytes.Clone(pool),
				VrfKeyHash:                 bytes.Clone(future.Vrf[:]),
				RewardAccount:              bytes.Clone(future.AccountAddress[1:]),
				RewardAccountCredentialTag: (future.AccountAddress[0] >> 4) & 1,
				Pledge:                     dbtypes.Uint64(future.Pledge),
				Cost:                       dbtypes.Uint64(future.Cost),
				Margin:                     &dbtypes.Rat{Rat: new(big.Rat).Set(future.Margin.Rat)},
				MetadataUrl:                url,
				MetadataHash:               hash,
				Owners:                     goldenOwners(future.Owners),
				Relays:                     goldenRelays(future.Relays),
				DepositAmount:              dbtypes.Uint64(entry.Deposit),
				AddedSlot:                  150,
			}
			if future.BlsKey != nil {
				registeredIn := uint64(0)
				next.LeiosKeyPublic = bytes.Clone(future.BlsKey.PublicKey)
				next.LeiosKeyPossessionProof = bytes.Clone(
					future.BlsKey.PossessionProof,
				)
				next.LeiosKeyRegistrationEpoch = &registeredIn
			}
			importGoldenRegistration(t, ls, next)
		}
		if entry.Retiring != nil {
			// After the pending registration, which would cancel it.
			seedStakePoolRetirement(t, ls, pool, *entry.Retiring, 155)
		}
		fxPoolDeposit(t, ls.db, pool, 156, entry.Deposit)
		if entry.Delegators != nil {
			for _, credential := range entry.Delegators.Items() {
				seedActiveDelegator(
					t, ls,
					credential.Credential[:],
					uint8(credential.CredType), // #nosec G115
					pool,
					true,
				)
			}
		}
	}
}

func importGoldenRegistration(
	t *testing.T,
	ls *LedgerState,
	reg *models.PoolRegistration,
) {
	t.Helper()
	require.NoError(t, fxImportPool(t, ls.db, t.Context(), nil, &models.Pool{
		PoolKeyHash:   reg.PoolKeyHash,
		VrfKeyHash:    reg.VrfKeyHash,
		RewardAccount: reg.RewardAccount,
		Margin:        reg.Margin,
		Pledge:        reg.Pledge,
		Cost:          reg.Cost,
	}, reg))
}

// TestQueryStakePoolState_MatchesLedgerGolden compares dingo's reply to the
// ledger's own golden bytes, for the pools, delegators, retirement and pending
// registration the golden file carries. The node is seeded from the golden's
// decoded values; the comparison is of the encoded reply against the file's
// bytes, so field order, set order, map order and every optional field are the
// ledger's.
func TestQueryStakePoolState_MatchesLedgerGolden(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		golden          string
		protocolVersion uint
	}{
		"conway":   {stakePoolStateConwayGolden, 10},
		"dijkstra": {stakePoolStateDijkstraGolden, 12},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			replies := ledgerGoldenReplies(t, tc.golden)
			require.Len(t, replies, 3)
			var withDelegators olocalstatequery.StakePoolStateResult
			_, err := cbor.Decode(replies[1], &withDelegators)
			require.NoError(t, err)
			require.Len(t, withDelegators.Results, 2)

			ls := newStakePoolStateLedger(t)
			placeStakePoolStateTip(t, ls, 160)
			setProtocolMajorEra(t, ls, tc.protocolVersion)
			seedGoldenStakePoolState(t, ls, withDelegators)
			var pools [][]byte
			for poolId := range withDelegators.Results {
				pools = append(pools, bytes.Clone(poolId[:]))
			}

			for _, c := range []struct {
				name              string
				includeDelegators bool
				pools             [][]byte
				want              []byte
			}{
				{"no pools", true, [][]byte{}, replies[0]},
				{"two pools with delegators", true, pools, replies[1]},
				{"two pools without delegators", false, pools, replies[2]},
				{"every pool without delegators", false, nil, replies[2]},
				{"every pool with delegators", true, nil, replies[1]},
			} {
				got, err := ls.Query(
					t.Context(),
					inLedgerEra(t, ls, stakePoolStateQuery(
						c.includeDelegators, c.pools,
					)),
					QueryPoint{},
				)
				require.NoError(t, err, c.name)
				wire, err := cbor.Encode(got)
				require.NoError(t, err, c.name)
				require.Equal(
					t,
					hex.EncodeToString(c.want),
					hex.EncodeToString(wire),
					c.name,
				)
			}
		})
	}
}

// TestQueryStakePoolState_BlsKeyOnlyFromProtocolVersion12 seeds the pools of
// the ledger's Dijkstra golden, whose first pool registered a BLS key, and
// answers at protocol versions 11 and 12. The ledger encodes the key, in the
// entry and in its pending registration, only from version 12, and below that
// the field is null rather than the key.
func TestQueryStakePoolState_BlsKeyOnlyFromProtocolVersion12(t *testing.T) {
	t.Parallel()
	replies := ledgerGoldenReplies(t, stakePoolStateDijkstraGolden)
	var golden olocalstatequery.StakePoolStateResult
	_, err := cbor.Decode(replies[1], &golden)
	require.NoError(t, err)
	var pool, publicKey []byte
	for poolId, entry := range golden.Results {
		if entry.BlsKey != nil {
			pool = bytes.Clone(poolId[:])
			publicKey = entry.BlsKey.Key
		}
	}
	require.NotEmpty(t, pool, "the golden has a pool with a BLS key")

	for _, tc := range []struct {
		protocolVersion uint
		wantKey         bool
	}{
		{10, false},
		{11, false},
		{12, true},
		{13, true},
	} {
		ls := newStakePoolStateLedger(t)
		placeStakePoolStateTip(t, ls, 160)
		setProtocolMajorEra(t, ls, tc.protocolVersion)
		seedGoldenStakePoolState(t, ls, golden)

		got := runStakePoolState(
			t, ls, stakePoolStateQuery(false, [][]byte{pool}),
		)
		entry := got[gledger.PoolId(pool)]
		require.NotNil(t, entry.FutureStakePoolParams)
		if tc.wantKey {
			require.NotNil(t, entry.BlsKey, "version %d", tc.protocolVersion)
			require.Equal(t, publicKey, entry.BlsKey.Key)
			require.Equal(t, uint64(200), entry.BlsKey.RegisteredIn)
			require.NotNil(t, entry.FutureStakePoolParams.BlsKey)
			continue
		}
		require.Nil(t, entry.BlsKey, "version %d", tc.protocolVersion)
		require.Nil(
			t,
			entry.FutureStakePoolParams.BlsKey,
			"version %d",
			tc.protocolVersion,
		)
	}
}
