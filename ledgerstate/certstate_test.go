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

package ledgerstate

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

const testPoolDeposit = uint64(500_000_000)

// encodeCborMap encodes a definite-length CBOR map from alternating
// key/value arguments. Entries are emitted in the order given.
func encodeCborMap(t *testing.T, pairs ...any) []byte {
	t.Helper()

	if len(pairs)%2 != 0 {
		t.Fatalf(
			"encodeCborMap needs key/value pairs, got %d values",
			len(pairs),
		)
	}
	entries := len(pairs) / 2
	if entries > 23 {
		t.Fatalf(
			"encodeCborMap only encodes short maps, got %d entries",
			entries,
		)
	}

	data := []byte{byte(0xa0 + entries)}
	for _, item := range pairs {
		raw, err := cbor.Encode(item)
		if err != nil {
			t.Fatalf("encoding map item: %v", err)
		}
		data = append(data, raw...)
	}
	return data
}

// testPoolParams builds the pool params value for a pool map entry. The
// operator is omitted because it is already the map key.
func testPoolParams(seed byte) []any {
	return []any{
		bytes.Repeat([]byte{seed + 1}, 32), // vrf
		uint64(500_000_000),                // pledge
		uint64(340_000_000),                // cost
		[]uint64{1, 20},                    // margin
		[]any{
			uint64(0),
			[]any{uint64(0), bytes.Repeat([]byte{seed + 2}, 28)},
		}, // reward account
		[]any{bytes.Repeat([]byte{seed + 3}, 28)}, // owners
		[]any{}, // relays
		[]any{}, // metadata
		testPoolDeposit,
		[]any{},
	}
}

// encodeTestPState encodes a Shelley-shaped PState:
// [poolParams, futurePoolParams, retiring, poolDeposits].
func encodeTestPState(
	t *testing.T,
	poolParams, futureParams, retiring, deposits []byte,
) []byte {
	t.Helper()

	pstate, err := cbor.Encode([]any{
		cbor.RawMessage(poolParams),
		cbor.RawMessage(futureParams),
		cbor.RawMessage(retiring),
		cbor.RawMessage(deposits),
	})
	if err != nil {
		t.Fatalf("encoding PState: %v", err)
	}
	return pstate
}

func poolByHash(pools []ParsedPool, hash []byte) *ParsedPool {
	for i := range pools {
		if bytes.Equal(pools[i].PoolKeyHash, hash) {
			return &pools[i]
		}
	}
	return nil
}

// A pool scheduled to retire must carry its retirement epoch and keep its
// deposit: it stays live, earning rewards and leading slots, until the
// boundary actually refunds the deposit.
func TestParsePStateDecodesPendingRetirements(t *testing.T) {
	t.Parallel()

	retiringHash := bytes.Repeat([]byte{0x11}, 28)
	stayingHash := bytes.Repeat([]byte{0x21}, 28)

	poolParams := encodeCborMap(
		t,
		retiringHash, testPoolParams(0x11),
		stayingHash, testPoolParams(0x21),
	)
	emptyMap := encodeCborMap(t)
	retiring := encodeCborMap(t, retiringHash, uint64(658))
	deposits := encodeCborMap(
		t,
		retiringHash, testPoolDeposit,
		stayingHash, testPoolDeposit,
	)

	pools, _, err := parsePStateWithRetirements(
		encodeTestPState(t, poolParams, emptyMap, retiring, deposits),
	)
	if err != nil {
		t.Fatalf("parsePState failed: %v", err)
	}
	if len(pools) != 2 {
		t.Fatalf("expected 2 pools, got %d", len(pools))
	}

	got := poolByHash(pools, retiringHash)
	if got == nil {
		t.Fatalf("retiring pool %x not parsed", retiringHash)
	}
	if got.RetiringEpoch == nil {
		t.Fatalf("expected a retirement epoch for pool %x", retiringHash)
	}
	if *got.RetiringEpoch != 658 {
		t.Fatalf(
			"retirement epoch mismatch: got %d, want 658",
			*got.RetiringEpoch,
		)
	}
	if got.Deposit != testPoolDeposit {
		t.Fatalf(
			"retiring pool lost its deposit: got %d, want %d",
			got.Deposit,
			testPoolDeposit,
		)
	}

	other := poolByHash(pools, stayingHash)
	if other == nil {
		t.Fatalf("pool %x not parsed", stayingHash)
	}
	if other.RetiringEpoch != nil {
		t.Fatalf(
			"pool %x is not retiring but got epoch %d",
			stayingHash,
			*other.RetiringEpoch,
		)
	}
	if other.Deposit != testPoolDeposit {
		t.Fatalf(
			"deposit mismatch: got %d, want %d",
			other.Deposit,
			testPoolDeposit,
		)
	}
}

// The deposits map has the same pool-key-hash -> uint64 shape as the
// retiring map, so it must never be mistaken for one.
func TestParsePStateDoesNotReadDepositsAsRetirements(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	poolParams := encodeCborMap(t, poolHash, testPoolParams(0x11))
	emptyMap := encodeCborMap(t)
	deposits := encodeCborMap(t, poolHash, testPoolDeposit)

	pools, _, err := parsePStateWithRetirements(
		encodeTestPState(t, poolParams, emptyMap, emptyMap, deposits),
	)
	if err != nil {
		t.Fatalf("parsePState failed: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("expected 1 pool, got %d", len(pools))
	}
	if pools[0].RetiringEpoch != nil {
		t.Fatalf(
			"deposits map read as a retirement epoch: %d",
			*pools[0].RetiringEpoch,
		)
	}
	if pools[0].Deposit != testPoolDeposit {
		t.Fatalf(
			"deposit mismatch: got %d, want %d",
			pools[0].Deposit,
			testPoolDeposit,
		)
	}
}

func TestParsePStateDoesNotReadSmallDepositsAsRetirements(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x12}, 28)
	poolParams := encodeCborMap(t, poolHash, testPoolParams(0x12))
	smallDeposit := encodeCborMap(t, poolHash, uint64(500_000))

	pools, _, err := parsePStateWithRetirements(
		encodeTestPState(
			t,
			poolParams,
			encodeCborMap(t),
			encodeCborMap(t),
			smallDeposit,
		),
	)
	if err != nil {
		t.Fatalf("parsePState failed: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("expected 1 pool, got %d", len(pools))
	}
	if pools[0].RetiringEpoch != nil {
		t.Fatalf(
			"small deposit map read as a retirement epoch: %d",
			*pools[0].RetiringEpoch,
		)
	}
}

// cardano-ledger removes a pool from psRetiring and psStakePoolParams
// together, so a small-uint map whose keys mostly do not name registered
// pools is some other map and must not schedule retirements.
func TestParsePStateRejectsRetiringMapOfUnknownPools(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)

	poolParams := encodeCborMap(t, poolHash, testPoolParams(0x11))
	emptyMap := encodeCborMap(t)
	notRetiring := encodeCborMap(
		t,
		poolHash, uint64(658),
		bytes.Repeat([]byte{0x77}, 28), uint64(3),
		bytes.Repeat([]byte{0x78}, 28), uint64(4),
	)
	deposits := encodeCborMap(t, poolHash, testPoolDeposit)

	pools, _, err := parsePStateWithRetirements(
		encodeTestPState(t, poolParams, emptyMap, notRetiring, deposits),
	)
	if err != nil {
		t.Fatalf("parsePState failed: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("expected 1 pool, got %d", len(pools))
	}
	if pools[0].RetiringEpoch != nil {
		t.Fatalf(
			"unknown-pool map accepted as retiring: epoch %d",
			*pools[0].RetiringEpoch,
		)
	}
}

// A pool whose params entry failed to parse is absent from the parsed pools,
// but that must not cost every other pool its retirement -- the all-or-nothing
// loss this decode exists to prevent.
func TestParsePStateKeepsRetirementsDespiteUnparsedPool(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	unparsedHash := bytes.Repeat([]byte{0x77}, 28)

	poolParams := encodeCborMap(t, poolHash, testPoolParams(0x11))
	emptyMap := encodeCborMap(t)
	retiring := encodeCborMap(
		t,
		poolHash, uint64(658),
		unparsedHash, uint64(659),
	)
	deposits := encodeCborMap(t, poolHash, testPoolDeposit)

	pools, _, err := parsePStateWithRetirements(
		encodeTestPState(t, poolParams, emptyMap, retiring, deposits),
	)
	if err != nil {
		t.Fatalf("parsePState failed: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("expected 1 pool, got %d", len(pools))
	}
	if pools[0].RetiringEpoch == nil {
		t.Fatalf(
			"retirement dropped because another pool was unparsed",
		)
	}
	if *pools[0].RetiringEpoch != 658 {
		t.Fatalf(
			"retirement epoch mismatch: got %d, want 658",
			*pools[0].RetiringEpoch,
		)
	}
}

func TestParsePStateRetainsUnparsedRetirementKeys(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	unparsedHash := bytes.Repeat([]byte{0x77}, 28)
	poolParams := encodeCborMap(t, poolHash, testPoolParams(0x11))
	retiring := encodeCborMap(
		t, poolHash, uint64(658), unparsedHash, uint64(659),
	)
	pools, retirements, err := parsePStateWithRetirements(
		encodeTestPState(
			t, poolParams, encodeCborMap(t), retiring, encodeCborMap(t),
		),
	)
	if err != nil {
		t.Fatalf("parsePState failed: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("expected 1 pool, got %d", len(pools))
	}
	if got := len(retirements[658]); got != 1 {
		t.Fatalf("expected one parsed retirement, got %d", got)
	}
	keys, ok := retirements[659]
	if !ok || len(keys) != 1 || !bytes.Equal(keys[0], unparsedHash) {
		t.Fatalf(
			"unparsed retirement key was not retained: %x",
			retirements[659],
		)
	}
}

// The Conway PState is a seven-element array whose order is not fixed, so
// the retiring map must still be found by shape.
func TestParsePStateConwayDecodesPendingRetirements(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	poolParams := encodeCborMap(t, poolHash, testPoolParams(0x11))
	emptyMap := encodeCborMap(t)
	deposits := encodeCborMap(t, poolHash, testPoolDeposit)
	retiring := encodeCborMap(t, poolHash, uint64(658))

	pstate, err := cbor.Encode([]any{
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(deposits),
		cbor.RawMessage(poolParams),
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(retiring),
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(emptyMap),
	})
	if err != nil {
		t.Fatalf("encoding Conway PState: %v", err)
	}

	pools, _, err := parsePStateConwayWithRetirements(pstate)
	if err != nil {
		t.Fatalf("parsePStateConway failed: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("expected 1 pool, got %d", len(pools))
	}
	if pools[0].RetiringEpoch == nil {
		t.Fatalf("expected a retirement epoch for pool %x", poolHash)
	}
	if *pools[0].RetiringEpoch != 658 {
		t.Fatalf(
			"retirement epoch mismatch: got %d, want 658",
			*pools[0].RetiringEpoch,
		)
	}
	if pools[0].Deposit != testPoolDeposit {
		t.Fatalf(
			"deposit mismatch: got %d, want %d",
			pools[0].Deposit,
			testPoolDeposit,
		)
	}
}

type testCredentialKey struct {
	cbor.StructAsArray
	Type uint64
	Hash [28]byte
}

type testPtr struct {
	cbor.StructAsArray
	Slot    uint64
	TxIndex uint64
	Cert    uint64
}

func TestParseCredentialMapConwayAccountState(t *testing.T) {
	t.Parallel()

	stakingKey := bytes.Repeat([]byte{0x11}, 28)
	poolHash := bytes.Repeat([]byte{0x22}, 28)
	drepHash := bytes.Repeat([]byte{0x33}, 28)

	data := encodeCredentialMapEntry(
		t,
		testCredentialKey{
			Type: 0,
			Hash: toFixed28(stakingKey),
		},
		[]any{
			uint64(101),
			uint64(202),
			poolHash,
			[]any{uint64(0), drepHash},
		},
	)

	accounts, err := parseCredentialMap(data)
	if err != nil {
		t.Fatalf("parseCredentialMap failed: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}

	acct := accounts[0]
	if !bytes.Equal(acct.StakingKey.Hash, stakingKey) {
		t.Fatalf("staking key mismatch: %x", acct.StakingKey.Hash)
	}
	if acct.Reward != 101 {
		t.Fatalf("expected reward 101, got %d", acct.Reward)
	}
	if acct.Deposit == nil || *acct.Deposit != 202 {
		t.Fatalf("expected deposit 202, got %v", acct.Deposit)
	}
	if !bytes.Equal(acct.PoolKeyHash, poolHash) {
		t.Fatalf("pool hash mismatch: %x", acct.PoolKeyHash)
	}
	if acct.DRepCred.Type != CredentialTypeKey {
		t.Fatalf("expected key drep, got type %d", acct.DRepCred.Type)
	}
	if !bytes.Equal(acct.DRepCred.Hash, drepHash) {
		t.Fatalf("drep hash mismatch: %x", acct.DRepCred.Hash)
	}
}

func TestParseCredentialMapShelleyAccountState(t *testing.T) {
	t.Parallel()

	stakingKey := bytes.Repeat([]byte{0x44}, 28)
	poolHash := bytes.Repeat([]byte{0x55}, 28)

	data := encodeCredentialMapEntry(
		t,
		testCredentialKey{
			Type: 0,
			Hash: toFixed28(stakingKey),
		},
		[]any{
			testPtr{Slot: 1, TxIndex: 2, Cert: 3},
			uint64(303),
			uint64(404),
			poolHash,
		},
	)

	accounts, err := parseCredentialMap(data)
	if err != nil {
		t.Fatalf("parseCredentialMap failed: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}

	acct := accounts[0]
	if acct.Reward != 303 {
		t.Fatalf("expected reward 303, got %d", acct.Reward)
	}
	if acct.Deposit == nil || *acct.Deposit != 404 {
		t.Fatalf("expected deposit 404, got %v", acct.Deposit)
	}
	if !bytes.Equal(acct.PoolKeyHash, poolHash) {
		t.Fatalf("pool hash mismatch: %x", acct.PoolKeyHash)
	}
}

func TestParseCredentialMapLegacyUMElem(t *testing.T) {
	t.Parallel()

	stakingKey := bytes.Repeat([]byte{0x66}, 28)
	poolHash := bytes.Repeat([]byte{0x77}, 28)

	data := encodeCredentialMapEntry(
		t,
		testCredentialKey{
			Type: 0,
			Hash: toFixed28(stakingKey),
		},
		[]any{
			[]uint64{505, 606},
			poolHash,
			[]any{uint64(2)},
		},
	)

	accounts, err := parseCredentialMap(data)
	if err != nil {
		t.Fatalf("parseCredentialMap failed: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}

	acct := accounts[0]
	if acct.Reward != 505 {
		t.Fatalf("expected reward 505, got %d", acct.Reward)
	}
	if acct.Deposit == nil || *acct.Deposit != 606 {
		t.Fatalf("expected deposit 606, got %v", acct.Deposit)
	}
	if !bytes.Equal(acct.PoolKeyHash, poolHash) {
		t.Fatalf("pool hash mismatch: %x", acct.PoolKeyHash)
	}
	if acct.DRepCred.Type != CredentialTypeAbstain {
		t.Fatalf("expected abstain drep, got type %d", acct.DRepCred.Type)
	}
}

func TestParseCredentialMapLegacyRewardOnlyDepositIsUnknown(t *testing.T) {
	t.Parallel()

	stakingKey := bytes.Repeat([]byte{0x78}, 28)
	data := encodeCredentialMapEntry(
		t,
		testCredentialKey{Type: 0, Hash: toFixed28(stakingKey)},
		[]any{[]uint64{707}},
	)

	accounts, err := parseCredentialMap(data)
	if err != nil {
		t.Fatalf("parseCredentialMap failed: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}
	if accounts[0].Deposit != nil {
		t.Fatalf("expected unknown deposit, got %d", *accounts[0].Deposit)
	}
}

func TestParseCredentialMapPresentZeroDeposit(t *testing.T) {
	t.Parallel()

	stakingKey := bytes.Repeat([]byte{0x79}, 28)
	data := encodeCredentialMapEntry(
		t,
		testCredentialKey{Type: 0, Hash: toFixed28(stakingKey)},
		[]any{uint64(808), uint64(0)},
	)

	accounts, err := parseCredentialMap(data)
	if err != nil {
		t.Fatalf("parseCredentialMap failed: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}
	if accounts[0].Deposit == nil || *accounts[0].Deposit != 0 {
		t.Fatalf("expected present zero deposit, got %v", accounts[0].Deposit)
	}
}

func TestParsePStateSelectsUTxOHDPoolMap(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	vrfHash := bytes.Repeat([]byte{0x22}, 32)
	rewardHash := bytes.Repeat([]byte{0x33}, 28)
	ownerHash := bytes.Repeat([]byte{0x44}, 28)
	metadataHash := bytes.Repeat([]byte{0x55}, 32)

	// UTxO-HD Preview snapshots may encode PState with an empty map at
	// index 0 and the active pool map at index 1. The active pool map
	// omits the operator from the value because it is already the map key.
	wrongMap := encodeCborMap(t)
	poolMap := encodeCredentialMapEntry(
		t,
		poolHash,
		[]any{
			vrfHash,
			uint64(500_000_000),
			uint64(340_000_000),
			[]uint64{1, 20},
			[]any{uint64(0), []any{uint64(0), rewardHash}},
			[]any{ownerHash},
			[]any{
				[]any{
					uint64(0),
					uint64(3001),
					[]byte{127, 0, 0, 1},
					nil,
				},
			},
			[]any{[]any{"https://pool.example", metadataHash}},
			uint64(500_000_000),
			[]any{},
		},
	)
	emptyMap, err := cbor.Encode(map[uint64]uint64{})
	if err != nil {
		t.Fatalf("encoding empty map: %v", err)
	}

	pstate, err := cbor.Encode([]any{
		cbor.RawMessage(wrongMap),
		cbor.RawMessage(poolMap),
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(emptyMap),
	})
	if err != nil {
		t.Fatalf("encoding PState: %v", err)
	}

	pools, _, err := parsePStateWithRetirements(pstate)
	if err != nil {
		t.Fatalf("parsePState failed: %v", err)
	}
	if len(pools) != 1 {
		t.Fatalf("expected 1 pool, got %d", len(pools))
	}

	pool := pools[0]
	if !bytes.Equal(pool.PoolKeyHash, poolHash) {
		t.Fatalf("pool hash mismatch: %x", pool.PoolKeyHash)
	}
	if !bytes.Equal(pool.VrfKeyHash, vrfHash) {
		t.Fatalf("vrf hash mismatch: %x", pool.VrfKeyHash)
	}
	if pool.Pledge != 500_000_000 {
		t.Fatalf("pledge mismatch: %d", pool.Pledge)
	}
	if pool.Cost != 340_000_000 {
		t.Fatalf("cost mismatch: %d", pool.Cost)
	}
	if pool.MarginNum != 1 || pool.MarginDen != 20 {
		t.Fatalf("margin mismatch: %d/%d", pool.MarginNum, pool.MarginDen)
	}
	if !bytes.Equal(pool.RewardAccount, rewardHash) {
		t.Fatalf("reward account mismatch: %x", pool.RewardAccount)
	}
	if pool.RewardAccountCredentialTag != 0 {
		t.Fatalf(
			"expected reward account credential tag 0, got %d",
			pool.RewardAccountCredentialTag,
		)
	}
	if len(pool.Owners) != 1 || !bytes.Equal(pool.Owners[0], ownerHash) {
		t.Fatalf("owners mismatch: %#v", pool.Owners)
	}
	if len(pool.Relays) != 1 || pool.Relays[0].Port == nil ||
		*pool.Relays[0].Port != 3001 {
		t.Fatalf("relays mismatch: %#v", pool.Relays)
	}
	if pool.MetadataUrl != "https://pool.example" ||
		!bytes.Equal(pool.MetadataHash, metadataHash) {
		t.Fatalf(
			"metadata mismatch: url=%q hash=%x",
			pool.MetadataUrl,
			pool.MetadataHash,
		)
	}
	if pool.Deposit != 500_000_000 {
		t.Fatalf("deposit mismatch: %d", pool.Deposit)
	}
}

func TestParsePStateDijkstraLeiosKeyField(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x61}, 28)
	vrfHash := bytes.Repeat([]byte{0x62}, 32)
	rewardHash := bytes.Repeat([]byte{0x63}, 28)
	ownerHash := bytes.Repeat([]byte{0x64}, 28)
	leiosKey := []any{
		bytes.Repeat([]byte{0x65}, 96),
		bytes.Repeat([]byte{0x66}, 48),
	}
	effectiveEpoch := uint64(7)
	stateKeyEpoch := uint64(1527)

	for _, tc := range []struct {
		name          string
		leiosKey      any
		wantEpoch     *uint64
		wantPublicLen int
		wantError     bool
	}{
		{name: "registered key", leiosKey: leiosKey},
		{name: "registered key with effective epoch", leiosKey: []any{leiosKey, uint64(7)}, wantEpoch: &effectiveEpoch},
		{name: "explicit null", leiosKey: nil},
		{
			// A pool state record stores the proven key alone, with the
			// epoch it was registered in and no possession proof.
			name: "state key without proof",
			leiosKey: []any{
				[]any{bytes.Repeat([]byte{0x67}, 192), stateKeyEpoch},
			},
			wantEpoch:     &stateKeyEpoch,
			wantPublicLen: 192,
		},
		{
			name: "malformed state key",
			leiosKey: []any{
				[]any{bytes.Repeat([]byte{0x67}, 95), stateKeyEpoch},
			},
			wantError: true,
		},
		{
			name: "malformed key",
			leiosKey: []any{
				bytes.Repeat([]byte{0x65}, 95),
				bytes.Repeat([]byte{0x66}, 48),
			},
			wantError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			poolMap := encodeCredentialMapEntry(
				t,
				poolHash,
				[]any{
					vrfHash,
					tc.leiosKey,
					uint64(500_000_000),
					uint64(340_000_000),
					[]uint64{1, 20},
					[]any{uint64(0), []any{uint64(0), rewardHash}},
					[]any{ownerHash},
					[]any{},
					nil,
					uint64(500_000_000),
					[]any{},
				},
			)
			pstate, err := cbor.Encode([]any{
				map[uint64]uint64{},
				cbor.RawMessage(poolMap),
				map[uint64]uint64{},
				map[uint64]uint64{},
			})
			if err != nil {
				t.Fatalf("encoding PState: %v", err)
			}

			pools, _, err := parsePStateWithRetirements(pstate)
			if tc.wantError {
				if err == nil {
					t.Fatal("expected malformed Leios key to fail")
				}
				return
			}
			if err != nil {
				t.Fatalf("parsePState failed: %v", err)
			}
			if len(pools) != 1 {
				t.Fatalf("expected 1 pool, got %d", len(pools))
			}

			pool := pools[0]
			if !bytes.Equal(pool.VrfKeyHash, vrfHash) {
				t.Fatalf("vrf hash mismatch: %x", pool.VrfKeyHash)
			}
			if tc.wantEpoch == nil {
				if pool.LeiosKeyRegistrationEpoch != nil {
					t.Fatalf(
						"unexpected registration epoch: %d",
						*pool.LeiosKeyRegistrationEpoch,
					)
				}
			} else if pool.LeiosKeyRegistrationEpoch == nil || *pool.LeiosKeyRegistrationEpoch != *tc.wantEpoch {
				t.Fatalf("registration epoch mismatch: %v", pool.LeiosKeyRegistrationEpoch)
			}
			if tc.wantPublicLen > 0 {
				if len(pool.LeiosKeyPublic) != tc.wantPublicLen {
					t.Fatalf(
						"Leios public key is %d bytes, want %d",
						len(pool.LeiosKeyPublic),
						tc.wantPublicLen,
					)
				}
				if len(pool.LeiosKeyPossessionProof) != 0 {
					t.Fatalf(
						"unexpected possession proof: %x",
						pool.LeiosKeyPossessionProof,
					)
				}
			}
			if pool.Pledge != 500_000_000 {
				t.Fatalf("pledge mismatch: %d", pool.Pledge)
			}
			if pool.Cost != 340_000_000 {
				t.Fatalf("cost mismatch: %d", pool.Cost)
			}
			if pool.MarginNum != 1 || pool.MarginDen != 20 {
				t.Fatalf(
					"margin mismatch: %d/%d",
					pool.MarginNum,
					pool.MarginDen,
				)
			}
			if !bytes.Equal(pool.RewardAccount, rewardHash) {
				t.Fatalf(
					"reward account mismatch: %x",
					pool.RewardAccount,
				)
			}
			if len(pool.Owners) != 1 ||
				!bytes.Equal(pool.Owners[0], ownerHash) {
				t.Fatalf("owners mismatch: %#v", pool.Owners)
			}
			if pool.Deposit != 500_000_000 {
				t.Fatalf("deposit mismatch: %d", pool.Deposit)
			}
		})
	}
}

// TestParseRewardAccountNormalizesAddressBytes verifies full reward
// addresses are stored as 28-byte hashes plus their credential tag.
func TestParseRewardAccountNormalizesAddressBytes(t *testing.T) {
	t.Parallel()

	rewardHash := bytes.Repeat([]byte{0x62}, 28)

	cases := []struct {
		name    string
		account []byte
		wantTag uint8
	}{
		{
			name:    "key reward address",
			account: append([]byte{0xe0}, rewardHash...),
			wantTag: 0,
		},
		{
			name:    "script reward address",
			account: append([]byte{0xf0}, rewardHash...),
			wantTag: 1,
		},
		{
			name:    "legacy hash only",
			account: rewardHash,
			wantTag: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := cbor.Encode(tc.account)
			if err != nil {
				t.Fatalf("encoding reward account: %v", err)
			}

			gotHash, gotTag, ok := parseRewardAccount(data)
			if !ok {
				t.Fatal("expected reward account to parse")
			}
			if !bytes.Equal(gotHash, rewardHash) {
				t.Fatalf("reward hash mismatch: %x", gotHash)
			}
			if gotTag != tc.wantTag {
				t.Fatalf("expected tag %d, got %d", tc.wantTag, gotTag)
			}
		})
	}
}

func encodeCredentialMapEntry(t *testing.T, key any, value any) []byte {
	t.Helper()

	keyRaw, err := cbor.Encode(key)
	if err != nil {
		t.Fatalf("encoding key: %v", err)
	}
	valueRaw, err := cbor.Encode(value)
	if err != nil {
		t.Fatalf("encoding value: %v", err)
	}

	data := append([]byte{0xa1}, keyRaw...)
	data = append(data, valueRaw...)
	return data
}

func TestParseCommitteeVStatePreservesTaggedAuthorizations(t *testing.T) {
	t.Parallel()

	keyHash := bytes.Repeat([]byte{0x11}, 28)
	scriptHash := bytes.Repeat([]byte{0x22}, 28)
	hotHash := bytes.Repeat([]byte{0x33}, 28)
	keyCredential, err := cbor.Encode([]any{uint64(0), keyHash})
	if err != nil {
		t.Fatal(err)
	}
	scriptCredential, err := cbor.Encode([]any{uint64(1), scriptHash})
	if err != nil {
		t.Fatal(err)
	}
	hotCredential, err := cbor.Encode([]any{uint64(1), hotHash})
	if err != nil {
		t.Fatal(err)
	}
	hotMap := append([]byte{0xa1}, keyCredential...)
	hotMap = append(hotMap, hotCredential...)
	resignMap := append([]byte{0xa1}, scriptCredential...)
	resignMap = append(resignMap, 0xf5)
	hotKeys, resignations, err := parseCommitteeVState(
		[][]byte{hotMap, resignMap},
	)
	if err != nil {
		t.Fatalf("parseCommitteeVState returned an error: %v", err)
	}
	if len(hotKeys) != 1 || len(resignations) != 1 {
		t.Fatalf(
			"unexpected committee state: %d authorizations, %d resignations",
			len(hotKeys),
			len(resignations),
		)
	}
	if hotKeys[0].Cold.Type != CredentialTypeKey ||
		hotKeys[0].Hot.Type != CredentialTypeScript {
		t.Fatalf("credential tags were not preserved: %#v", hotKeys[0])
	}
	if resignations[0].Type != CredentialTypeScript {
		t.Fatalf(
			"resignation credential tag was not preserved: %#v",
			resignations[0],
		)
	}
}

func TestParseVStateAddsDormantEpochsToDRepExpiry(t *testing.T) {
	t.Parallel()

	credential, err := cbor.Encode([]any{
		uint64(CredentialTypeKey),
		bytes.Repeat([]byte{0x44}, 28),
	})
	require.NoError(t, err)
	state, err := cbor.Encode([]any{uint64(10), nil, uint64(500)})
	require.NoError(t, err)
	drepMap := append([]byte{0xa1}, credential...)
	drepMap = append(drepMap, state...)
	encodedVState, err := cbor.Encode([]any{cbor.RawMessage(drepMap), map[any]any{}, uint64(3)})
	require.NoError(t, err)

	dreps, _, _, dormant, err := parseVState(encodedVState)
	require.NoError(t, err)
	require.Equal(t, uint64(3), dormant)
	require.Len(t, dreps, 1)
	require.Equal(t, uint64(13), dreps[0].ExpiryEpoch)
}

func TestParseVStateReadsDormancyAfterFlattenedCommitteeState(t *testing.T) {
	t.Parallel()

	credential, err := cbor.Encode([]any{
		uint64(CredentialTypeKey),
		bytes.Repeat([]byte{0x47}, 28),
	})
	require.NoError(t, err)
	drepState, err := cbor.Encode([]any{uint64(10), nil, uint64(500)})
	require.NoError(t, err)
	drepMap := append([]byte{0xa1}, credential...)
	drepMap = append(drepMap, drepState...)
	_, resignMap := committeeVStateFixture(t)
	hotMap := []byte{0xa0}

	encodedVState, err := cbor.Encode([]any{
		cbor.RawMessage(drepMap),
		cbor.RawMessage(hotMap),
		cbor.RawMessage(resignMap),
		uint64(3),
	})
	require.NoError(t, err)

	dreps, hotKeys, resignations, dormant, err := parseVState(encodedVState)
	require.NoError(t, err)
	require.Equal(t, uint64(3), dormant)
	require.Len(t, dreps, 1)
	require.Equal(t, uint64(13), dreps[0].ExpiryEpoch)
	require.Empty(t, hotKeys)
	require.Len(t, resignations, 1)
}

func toFixed28(src []byte) [28]byte {
	var dst [28]byte
	copy(dst[:], src)
	return dst
}

// committeeVStateFixture builds a committee hot-key map and resignation map
// with distinguishable credential tags.
func committeeVStateFixture(t *testing.T) (hotMap, resignMap []byte) {
	t.Helper()
	keyHash := bytes.Repeat([]byte{0x44}, 28)
	scriptHash := bytes.Repeat([]byte{0x55}, 28)
	hotHash := bytes.Repeat([]byte{0x66}, 28)
	keyCredential, err := cbor.Encode([]any{uint64(0), keyHash})
	if err != nil {
		t.Fatal(err)
	}
	scriptCredential, err := cbor.Encode([]any{uint64(1), scriptHash})
	if err != nil {
		t.Fatal(err)
	}
	hotCredential, err := cbor.Encode([]any{uint64(0), hotHash})
	if err != nil {
		t.Fatal(err)
	}
	hotMap = append([]byte{0xa1}, keyCredential...)
	hotMap = append(hotMap, hotCredential...)
	resignMap = append([]byte{0xa1}, scriptCredential...)
	resignMap = append(resignMap, 0xf5)
	return hotMap, resignMap
}

// A nested committee state followed by a dormant-epoch field must still be
// unwrapped; the field count cannot be the signal.
func TestParseCommitteeVStateUnwrapsNestedStateWithTrailingFields(
	t *testing.T,
) {
	t.Parallel()

	hotMap, resignMap := committeeVStateFixture(t)
	nested := append([]byte{0x82}, hotMap...)
	nested = append(nested, resignMap...)

	hotKeys, resignations, err := parseCommitteeVState(
		// [committeeState, dormantEpoch]
		[][]byte{nested, {0x00}},
	)
	if err != nil {
		t.Fatalf("parseCommitteeVState returned an error: %v", err)
	}
	if len(hotKeys) != 1 || len(resignations) != 1 {
		t.Fatalf(
			"nested committee state was dropped: %d authorizations, %d resignations",
			len(hotKeys),
			len(resignations),
		)
	}
	if hotKeys[0].Cold.Type != CredentialTypeKey {
		t.Fatalf("cold credential tag not preserved: %#v", hotKeys[0])
	}
	if resignations[0].Type != CredentialTypeScript {
		t.Fatalf("resignation tag not preserved: %#v", resignations[0])
	}
}

// The flattened Conway CertState inlines the VState fields, so committee state
// must be recovered there too rather than silently dropped.
func TestParseCertStateConwayRecoversCommitteeState(t *testing.T) {
	t.Parallel()

	hotMap, resignMap := committeeVStateFixture(t)
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}

	drepHash := bytes.Repeat([]byte{0x88}, 28)
	drepCredential, err := cbor.Encode([]any{uint64(0), drepHash})
	if err != nil {
		t.Fatal(err)
	}
	drepMap := append([]byte{0xa1}, drepCredential...)
	drepState, err := cbor.Encode([]any{uint64(0), nil, uint64(0)})
	require.NoError(t, err)
	drepMap = append(drepMap, drepState...)

	// DState must be the largest credential-keyed map so it is identified
	// ahead of the DRep and committee maps.
	dstate := []byte{0xa2}
	for _, tag := range []byte{0x77, 0x78} {
		delegatorCredential, err := cbor.Encode(
			[]any{uint64(0), bytes.Repeat([]byte{tag}, 28)},
		)
		if err != nil {
			t.Fatal(err)
		}
		dstate = append(dstate, delegatorCredential...)
		dstate = append(dstate, 0x80)
	}

	certState := [][]byte{
		drepMap,
		hotMap,
		resignMap,
		poolState,
		dstate,
		{0x00},
	}
	result, err := parseCertStateConway(certState)
	if err != nil {
		t.Logf("parse warnings: %v", err)
	}
	if result == nil {
		t.Fatal("no parsed cert state")
	}
	if len(result.CommitteeHotKeys) != 1 {
		t.Fatalf(
			"committee authorizations were dropped: %#v",
			result.CommitteeHotKeys,
		)
	}
	if len(result.CommitteeResignations) != 1 {
		t.Fatalf(
			"committee resignations were dropped: %#v",
			result.CommitteeResignations,
		)
	}
	if result.CommitteeHotKeys[0].Cold.Type != CredentialTypeKey {
		t.Fatalf(
			"cold credential tag not preserved: %#v",
			result.CommitteeHotKeys[0],
		)
	}
	if result.CommitteeResignations[0].Type != CredentialTypeScript {
		t.Fatalf(
			"resignation tag not preserved: %#v",
			result.CommitteeResignations[0],
		)
	}
}

func TestParseDRepMapPreservesReverseDelegators(t *testing.T) {
	t.Parallel()

	drepHash := bytes.Repeat([]byte{0x49}, 28)
	delegatorKey := bytes.Repeat([]byte{0x4a}, 28)
	delegatorScript := bytes.Repeat([]byte{0x4b}, 28)
	drepCredential, err := cbor.Encode([]any{uint64(CredentialTypeKey), drepHash})
	require.NoError(t, err)
	delegatorKeyCredential, err := cbor.Encode([]any{uint64(CredentialTypeKey), delegatorKey})
	require.NoError(t, err)
	delegatorScriptCredential, err := cbor.Encode([]any{uint64(CredentialTypeScript), delegatorScript})
	require.NoError(t, err)
	drepState, err := cbor.Encode([]any{
		uint64(50), nil, uint64(500),
		[]cbor.RawMessage{delegatorKeyCredential, delegatorScriptCredential},
	})
	require.NoError(t, err)
	drepMap := append([]byte{0xa1}, drepCredential...)
	drepMap = append(drepMap, drepState...)

	dreps, err := parseDRepMap(drepMap)
	require.NoError(t, err)
	require.Len(t, dreps, 1)
	require.Equal(t, uint64(CredentialTypeKey), dreps[0].Credential.Type)
	require.Equal(t, drepHash, dreps[0].Credential.Hash)
	require.Equal(t, []Credential{
		{Type: CredentialTypeKey, Hash: delegatorKey},
		{Type: CredentialTypeScript, Hash: delegatorScript},
	}, dreps[0].Delegators)
}

func TestParseDRepMapRejectsMalformedStateFields(t *testing.T) {
	t.Parallel()
	credential, err := cbor.Encode([]any{
		uint64(CredentialTypeKey), bytes.Repeat([]byte{0x41}, 28),
	})
	require.NoError(t, err)
	for name, state := range map[string][]any{
		"expiry":                {"10", nil, uint64(500)},
		"anchor":                {uint64(10), "invalid", uint64(500)},
		"anchor hash too short": {uint64(10), []any{"url", bytes.Repeat([]byte{0x55}, 31)}, uint64(500)},
		"deposit":               {uint64(10), nil, "500"},
	} {
		t.Run(name, func(t *testing.T) {
			rawState, encodeErr := cbor.Encode(state)
			require.NoError(t, encodeErr)
			drepMap := append([]byte{0xa1}, credential...)
			drepMap = append(drepMap, rawState...)
			_, parseErr := parseDRepMap(drepMap)
			require.Error(t, parseErr)
		})
	}
}

// TestParseCertStateConwayAddsFlattenedDormancyToDRepExpiry pins the
// flattened Mithril CertState layout where the dormant count follows the
// nested committee state after the DRep map.
func TestParseCertStateConwayAddsFlattenedDormancyToDRepExpiry(t *testing.T) {
	t.Parallel()

	credential, err := cbor.Encode([]any{
		uint64(CredentialTypeKey),
		bytes.Repeat([]byte{0x44}, 28),
	})
	require.NoError(t, err)
	drepState, err := cbor.Encode([]any{uint64(10), nil, uint64(500)})
	require.NoError(t, err)
	drepMap := append([]byte{0xa1}, credential...)
	drepMap = append(drepMap, drepState...)

	hotMap, resignMap := committeeVStateFixture(t)
	committeeState := append([]byte{0x82}, hotMap...)
	committeeState = append(committeeState, resignMap...)
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}
	dstate := []byte{0xa2}
	for _, tag := range []byte{0x77, 0x78} {
		delegator, encodeErr := cbor.Encode(
			[]any{uint64(CredentialTypeKey), bytes.Repeat([]byte{tag}, 28)},
		)
		require.NoError(t, encodeErr)
		dstate = append(dstate, delegator...)
		dstate = append(dstate, 0x80)
	}

	result, err := parseCertStateConway([][]byte{
		drepMap,
		committeeState,
		{0x03},
		poolState,
		dstate,
		{0x00},
	})
	if err != nil {
		t.Logf("parse warnings: %v", err)
	}
	require.NotNil(t, result)
	require.Equal(t, uint64(3), result.DormantEpochs)
	require.Len(t, result.DReps, 1)
	require.Equal(t, uint64(13), result.DReps[0].ExpiryEpoch)
}

func TestParseCertStateConwayRejectsMalformedDRepDelegators(t *testing.T) {
	t.Parallel()

	credential, err := cbor.Encode([]any{
		uint64(CredentialTypeKey),
		bytes.Repeat([]byte{0x46}, 28),
	})
	require.NoError(t, err)
	drepState, err := cbor.Encode([]any{
		uint64(10), nil, uint64(500), "malformed delegator list",
	})
	require.NoError(t, err)
	drepMap := append([]byte{0xa1}, credential...)
	drepMap = append(drepMap, drepState...)
	dstate := []byte{0xa4}
	for i := range 4 {
		accountMapEntry := encodeCredentialMapEntry(
			t,
			[]any{
				uint64(CredentialTypeKey),
				bytes.Repeat([]byte{byte(0x50 + i)}, 28),
			},
			[]any{uint64(0), uint64(0)},
		)
		dstate = append(dstate, accountMapEntry[1:]...)
	}
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}

	certStateCBOR, err := cbor.Encode([]any{
		cbor.RawMessage(drepMap),
		cbor.RawMessage([]byte{0xa0}),
		uint64(3),
		cbor.RawMessage(poolState),
		cbor.RawMessage(dstate),
		uint64(0),
	})
	require.NoError(t, err)

	result, err := ParseCertState(certStateCBOR)
	require.ErrorContains(t, err, "decoding DRep delegators")
	require.Nil(t, result, "a malformed selected DRep map must not yield partial imported state")
}

func TestParseCertStateConwayIgnoresUnrelatedIntegerAfterDRepMap(t *testing.T) {
	t.Parallel()

	credential, err := cbor.Encode([]any{
		uint64(CredentialTypeKey),
		bytes.Repeat([]byte{0x45}, 28),
	})
	require.NoError(t, err)
	drepState, err := cbor.Encode([]any{uint64(10), nil, uint64(500)})
	require.NoError(t, err)
	drepMap := append([]byte{0xa1}, credential...)
	drepMap = append(drepMap, drepState...)
	dstate := []byte{0xa2}
	for _, tag := range []byte{0x76, 0x77} {
		delegator, encodeErr := cbor.Encode([]any{
			uint64(CredentialTypeKey),
			bytes.Repeat([]byte{tag}, 28),
		})
		require.NoError(t, encodeErr)
		dstate = append(dstate, delegator...)
		dstate = append(dstate, 0x80)
	}
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}

	result, err := parseCertStateConway([][]byte{
		drepMap,
		{0x00}, // unrelated field; the following integer is not VState dormancy
		{0x03},
		poolState,
		dstate,
		{0x00},
	})
	if err != nil {
		t.Logf("parse warnings: %v", err)
	}
	require.NotNil(t, result)
	require.Zero(t, result.DormantEpochs)
	require.Len(t, result.DReps, 1)
	require.Equal(t, uint64(10), result.DReps[0].ExpiryEpoch)
}

// DState and ccHotKeys are both credential-keyed, so picking DState by map size
// alone claimed the committee map whenever DState was empty or smaller.
func TestParseCertStateConwayCommitteeSurvivesSmallDState(t *testing.T) {
	t.Parallel()

	hotMap, resignMap := committeeVStateFixture(t)
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}
	drepHash := bytes.Repeat([]byte{0x8a}, 28)
	drepCredential, err := cbor.Encode([]any{uint64(0), drepHash})
	if err != nil {
		t.Fatal(err)
	}
	drepMap := append([]byte{0xa1}, drepCredential...)
	drepMap = append(drepMap, 0x80)

	smallDState := func(t *testing.T) []byte {
		t.Helper()
		delegator, err := cbor.Encode(
			[]any{uint64(0), bytes.Repeat([]byte{0x8b}, 28)},
		)
		if err != nil {
			t.Fatal(err)
		}
		out := append([]byte{0xa1}, delegator...)
		return append(out, 0x80)
	}

	for _, test := range []struct {
		name   string
		dstate []byte
	}{
		{name: "empty DState", dstate: []byte{0xa0}},
		{name: "DState smaller than the committee map", dstate: smallDState(t)},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := parseCertStateConway([][]byte{
				drepMap,
				hotMap,
				resignMap,
				poolState,
				test.dstate,
				{0x00},
			})
			if err != nil {
				t.Logf("parse warnings: %v", err)
			}
			if result == nil {
				t.Fatal("no parsed cert state")
			}
			if len(result.CommitteeHotKeys) != 1 {
				t.Fatalf(
					"committee authorizations were dropped: %#v",
					result.CommitteeHotKeys,
				)
			}
			if len(result.CommitteeResignations) != 1 {
				t.Fatalf(
					"committee resignations were dropped: %#v",
					result.CommitteeResignations,
				)
			}
		})
	}
}

// DState and the DRep map are both credential-keyed, so picking DState by map
// size alone claimed the DRep map whenever it had more bytes, dropping every
// stake account.
func TestParseCertStateConwayAccountsSurviveLargerDRepMap(t *testing.T) {
	t.Parallel()

	hotMap, resignMap := committeeVStateFixture(t)
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}

	encodeCredential := func(tag byte) []byte {
		t.Helper()
		out, err := cbor.Encode(
			[]any{uint64(0), bytes.Repeat([]byte{tag}, 28)},
		)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	encodeValue := func(value any) []byte {
		t.Helper()
		out, err := cbor.Encode(value)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	// DRepState = [expiry, anchor, deposit, delegators]
	drepMap := []byte{0xa3}
	for _, tag := range []byte{0x21, 0x22, 0x23} {
		drepMap = append(drepMap, encodeCredential(tag)...)
		drepMap = append(drepMap, encodeValue([]any{
			uint64(500),
			[]any{"https://example.com/drep", bytes.Repeat([]byte{tag}, 32)},
			uint64(500000000),
			[]any{},
		})...)
	}

	// ConwayAccountState = [balance, deposit, pool, drep]
	accountKey := encodeCredential(0x31)
	dstate := append([]byte{0xa1}, accountKey...)
	dstate = append(dstate, encodeValue([]any{
		uint64(7), uint64(2000000), bytes.Repeat([]byte{0x41}, 28), nil,
	})...)
	if len(dstate) >= len(drepMap) {
		t.Fatalf(
			"fixture must make DState (%d bytes) smaller than "+
				"the DRep map (%d)",
			len(dstate), len(drepMap),
		)
	}

	result, err := parseCertStateConway([][]byte{
		drepMap,
		hotMap,
		resignMap,
		poolState,
		dstate,
		{0x00},
	})
	if err != nil {
		t.Logf("parse warnings: %v", err)
	}
	if result == nil {
		t.Fatal("no parsed cert state")
	}
	if len(result.Accounts) != 1 {
		t.Fatalf("stake accounts were dropped: %#v", result.Accounts)
	}
	if result.Accounts[0].Reward != 7 {
		t.Fatalf("account reward = %d, want 7", result.Accounts[0].Reward)
	}
	if len(result.DReps) != 3 {
		t.Fatalf("DReps = %d, want 3", len(result.DReps))
	}
	if len(result.CommitteeHotKeys) != 1 {
		t.Fatalf(
			"committee hot keys = %d, want 1",
			len(result.CommitteeHotKeys),
		)
	}
}

// A DRep registered without an anchor encodes it as null, which leaves its
// state reading as [uint, null, uint, set]. A null must not decode as an
// account's deposit, or a larger anchorless DRep map is taken for DState.
func TestParseCertStateConwayAccountsSurviveLargerAnchorlessDRepMap(
	t *testing.T,
) {
	t.Parallel()

	hotMap, resignMap := committeeVStateFixture(t)
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}
	encode := func(value any) []byte {
		t.Helper()
		out, err := cbor.Encode(value)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	credential := func(tag byte) []byte {
		return encode([]any{uint64(0), bytes.Repeat([]byte{tag}, 28)})
	}

	drepMap := []byte{0xa3}
	for _, tag := range []byte{0x21, 0x22, 0x23} {
		drepMap = append(drepMap, credential(tag)...)
		drepMap = append(drepMap, encode([]any{
			uint64(500), nil, uint64(500000000), []any{},
		})...)
	}
	dstate := append([]byte{0xa1}, credential(0x31)...)
	dstate = append(dstate, encode([]any{
		uint64(7), uint64(2000000), bytes.Repeat([]byte{0x41}, 28), nil,
	})...)
	if len(dstate) >= len(drepMap) {
		t.Fatalf("DState (%d bytes) must be smaller than the DRep map (%d)",
			len(dstate), len(drepMap))
	}

	result, err := parseCertStateConway([][]byte{
		drepMap, hotMap, resignMap, poolState, dstate, {0x00},
	})
	if err != nil {
		t.Logf("parse warnings: %v", err)
	}
	if result == nil {
		t.Fatal("no parsed cert state")
	}
	if len(result.Accounts) != 1 || result.Accounts[0].Reward != 7 {
		t.Fatalf("stake accounts were dropped: %#v", result.Accounts)
	}
	if len(result.DReps) != 3 {
		t.Fatalf("DReps = %d, want 3", len(result.DReps))
	}
}

// TestParseCommitteeVStateAuthorizationSumType covers the encoding mainnet
// actually uses. The committee map's values are the CommitteeAuthorization sum
// type, [0, hot_credential] for an authorization and [1, maybe_anchor] for a
// resignation. Before the fix, parseCommitteeHotCredential accepted only a bare
// credential or a one-element wrapper, so every real entry was skipped and
// auth_committee_hot was imported empty -- which made every constitutional
// committee vote fail the Conway unknown-voter rule.
func TestParseCommitteeVStateAuthorizationSumType(t *testing.T) {
	coldHash := toFixed28(bytes.Repeat([]byte{0x11}, 28))
	hotHash := toFixed28(bytes.Repeat([]byte{0x22}, 28))
	resignedCold := toFixed28(bytes.Repeat([]byte{0x33}, 28))

	coldCred, err := cbor.Encode([]any{uint64(1), coldHash})
	if err != nil {
		t.Fatal(err)
	}
	resignedCred, err := cbor.Encode([]any{uint64(0), resignedCold})
	if err != nil {
		t.Fatal(err)
	}
	// value = [0, [1, hotHash]]  -- CommitteeHotCredential
	authValue, err := cbor.Encode(
		[]any{uint64(0), []any{uint64(1), hotHash}},
	)
	if err != nil {
		t.Fatal(err)
	}
	// value = [1, []]  -- CommitteeMemberResigned with SNothing, which is
	// how encodeStrictMaybe writes an absent anchor.
	resignValue, err := cbor.Encode([]any{uint64(1), []any{}})
	if err != nil {
		t.Fatal(err)
	}

	committeeMap := []byte{0xa2}
	committeeMap = append(committeeMap, coldCred...)
	committeeMap = append(committeeMap, authValue...)
	committeeMap = append(committeeMap, resignedCred...)
	committeeMap = append(committeeMap, resignValue...)

	hotKeys, resignations, err := parseCommitteeVState(
		[][]byte{committeeMap, {0x00}},
	)
	if err != nil {
		t.Fatalf("parseCommitteeVState returned an error: %v", err)
	}
	if len(hotKeys) != 1 {
		t.Fatalf("expected 1 authorization, got %d", len(hotKeys))
	}
	if len(resignations) != 1 {
		t.Fatalf("expected 1 resignation, got %d", len(resignations))
	}
	if hotKeys[0].Cold.Type != CredentialTypeScript {
		t.Fatalf("cold credential tag lost: %#v", hotKeys[0].Cold)
	}
	if hotKeys[0].Hot.Type != CredentialTypeScript {
		t.Fatalf("hot credential tag lost: %#v", hotKeys[0].Hot)
	}
	if !bytes.Equal(hotKeys[0].Hot.Hash, hotHash[:]) {
		t.Fatalf("hot credential hash mismatch: %x", hotKeys[0].Hot.Hash)
	}
	if resignations[0].Type != CredentialTypeKey {
		t.Fatalf("resignation tag lost: %#v", resignations[0])
	}
}

// TestParseCommitteeVStateFailsLoudOnUndecodableEntries asserts that a
// committee map with entries none of which can be decoded is an error rather
// than a silently empty result. Returning empty here is indistinguishable from
// a genuinely unauthorized committee, which is how the mainnet halt went
// unnoticed through an entire bootstrap.
func TestParseCommitteeVStateFailsLoudOnUndecodableEntries(t *testing.T) {
	coldHash := toFixed28(bytes.Repeat([]byte{0x44}, 28))
	coldCred, err := cbor.Encode([]any{uint64(1), coldHash})
	if err != nil {
		t.Fatal(err)
	}
	// A value shape the parser does not recognise: a 3-element array.
	badValue, err := cbor.Encode([]any{uint64(9), uint64(9), uint64(9)})
	if err != nil {
		t.Fatal(err)
	}
	committeeMap := []byte{0xa1}
	committeeMap = append(committeeMap, coldCred...)
	committeeMap = append(committeeMap, badValue...)

	hotKeys, resignations, err := parseCommitteeVState(
		[][]byte{committeeMap, {0x00}},
	)
	if err == nil {
		t.Fatalf(
			"expected an error, got %d hot keys and %d resignations",
			len(hotKeys),
			len(resignations),
		)
	}
}

// TestParseCommitteeAuthorizationRejectsNonAnchorResignation is the near miss
// that matters: [1, <uint>] is a two-element array tagged as a resignation but
// carries no valid StrictMaybe Anchor. Accepting it would widen
// looksLikeCommitteeCredentialMap enough for the Conway element scan to
// misidentify an unrelated credential-keyed map as the committee map.
func TestParseCommitteeAuthorizationRejectsNonAnchorResignation(t *testing.T) {
	bad, err := cbor.Encode([]any{uint64(1), uint64(12345)})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := parseCommitteeAuthorization(bad); err == nil {
		t.Fatal("expected [1, uint] to be rejected as a resignation")
	}

	// SNothing is an empty array, so that is the absent anchor that parses.
	good, err := cbor.Encode([]any{uint64(1), []any{}})
	if err != nil {
		t.Fatal(err)
	}
	_, resigned, err := parseCommitteeAuthorization(good)
	if err != nil {
		t.Fatalf("[1, []] should parse as a resignation: %v", err)
	}
	if !resigned {
		t.Fatal("[1, []] should be flagged as resigned")
	}

	// CBOR null is what the certificate codec writes, not the ledger state's
	// StrictMaybe, and decodeStrictMaybe refuses it.
	nullPayload, err := cbor.Encode([]any{uint64(1), nil})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := parseCommitteeAuthorization(nullPayload); err == nil {
		t.Fatal("[1, null] is not a StrictMaybe encoding and must be rejected")
	}

	// And a map whose values are [1, <uint>] must not look like a committee.
	credential, err := cbor.Encode(
		[]any{uint64(0), toFixed28(bytes.Repeat([]byte{0x55}, 28))},
	)
	if err != nil {
		t.Fatal(err)
	}
	m := append([]byte{0xa1}, credential...)
	m = append(m, bad...)
	if looksLikeCommitteeCredentialMap(m) {
		t.Fatal("a [1, uint]-valued map must not look like a committee map")
	}
}

// anchorCBOR builds an anchor, [url, hash], with a hash of the given length.
func anchorCBOR(t *testing.T, hashLen int) []byte {
	t.Helper()
	anchor, err := cbor.Encode(
		[]any{"https://example.com", bytes.Repeat([]byte{0x77}, hashLen)},
	)
	if err != nil {
		t.Fatal(err)
	}
	return anchor
}

// TestParseCommitteeAuthorizationRejectsMalformedAnchor closes the fail-open
// gap in the resignation branch. [1, [1]] is tagged as a resignation and its
// payload is an array, but not a well-formed anchor, so it must reach the
// undecodable-entry error path rather than import as a resignation.
func TestParseCommitteeAuthorizationRejectsMalformedAnchor(t *testing.T) {
	t.Parallel()

	good32 := anchorCBOR(t, 32)

	// [anchor] -- SJust, the one-element StrictMaybe wrapper.
	wrapped, err := cbor.Encode([]any{cbor.RawMessage(good32)})
	if err != nil {
		t.Fatal(err)
	}
	valid := map[string][]byte{
		"empty array (SNothing)": {0x80},
		"wrapped anchor (SJust)": wrapped,
	}

	for name, payload := range valid {
		entry, err := cbor.Encode(
			[]any{uint64(1), cbor.RawMessage(payload)},
		)
		if err != nil {
			t.Fatal(err)
		}
		_, resigned, err := parseCommitteeAuthorization(entry)
		if err != nil {
			t.Fatalf("%s should parse as a resignation: %v", name, err)
		}
		if !resigned {
			t.Fatalf("%s should be flagged as resigned", name)
		}
	}

	shortHash, err := cbor.Encode(
		[]any{uint64(1), cbor.RawMessage(anchorCBOR(t, 31))},
	)
	if err != nil {
		t.Fatal(err)
	}
	nestedScalar, err := cbor.Encode([]any{uint64(1), []any{uint64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	threeField, err := cbor.Encode(
		[]any{
			uint64(1),
			[]any{
				"https://example.com",
				bytes.Repeat([]byte{0x77}, 32),
				uint64(9),
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	swapped, err := cbor.Encode(
		[]any{
			uint64(1),
			[]any{bytes.Repeat([]byte{0x77}, 32), "https://example.com"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	nullPayload, err := cbor.Encode([]any{uint64(1), nil})
	if err != nil {
		t.Fatal(err)
	}
	bareAnchor, err := cbor.Encode(
		[]any{uint64(1), cbor.RawMessage(good32)},
	)
	if err != nil {
		t.Fatal(err)
	}

	for name, entry := range map[string][]byte{
		"array of a scalar":     nestedScalar,
		"anchor hash too short": shortHash,
		"three-field anchor":    threeField,
		"url and hash swapped":  swapped,
		// Neither is a StrictMaybe encoding; decodeStrictMaybe refuses both.
		"null payload": nullPayload,
		"bare anchor":  bareAnchor,
	} {
		if _, _, err := parseCommitteeAuthorization(entry); err == nil {
			t.Fatalf("%s must not decode as a resignation", name)
		}
	}
}

func TestParseGovActionStateRequiresThirtyTwoByteAnchorHash(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		hashLen int
		wantErr bool
	}{
		{name: "valid", hashLen: 32},
		{name: "short", hashLen: 31, wantErr: true},
		{name: "empty", hashLen: 0, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			anchor := []any{
				"https://example.invalid/proposal.json",
				bytes.Repeat([]byte{0x0a}, tc.hashLen),
			}
			data, err := cbor.Encode([]any{
				[]any{bytes.Repeat([]byte{0x01}, 32), uint64(0)},
				map[uint64]uint64{},
				map[uint64]uint64{},
				map[uint64]uint64{},
				[]any{uint64(0), []byte{}, []any{uint64(6)}, anchor},
				uint64(0),
				uint64(0),
			})
			require.NoError(t, err)
			proposal, err := parseGovActionState(data)
			if tc.wantErr {
				require.ErrorContains(t, err, "gov action anchor hash")
				require.Nil(t, proposal)
				return
			}
			require.NoError(t, err)
			require.Equal(t, anchor[1], proposal.AnchorHash)
		})
	}
}

// TestParseCommitteeVStateRejectsMalformedResignationMap is the same gap at the
// map level: a committee map whose every value is a malformed resignation must
// fail the import loudly instead of yielding an empty committee, and must not
// satisfy looksLikeCommitteeCredentialMap for the Conway element scan.
func TestParseCommitteeVStateRejectsMalformedResignationMap(t *testing.T) {
	t.Parallel()

	credential, err := cbor.Encode(
		[]any{uint64(0), toFixed28(bytes.Repeat([]byte{0x66}, 28))},
	)
	if err != nil {
		t.Fatal(err)
	}
	malformed, err := cbor.Encode([]any{uint64(1), []any{uint64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	m := append([]byte{0xa1}, credential...)
	m = append(m, malformed...)

	if looksLikeCommitteeCredentialMap(m) {
		t.Fatal(
			"a malformed-resignation map must not look like a committee map",
		)
	}
	if _, _, err := parseCommitteeVState([][]byte{m, {0x00}}); err == nil {
		t.Fatal("a committee map of undecodable entries must fail the import")
	}
}

// TestParseCommitteeVStateFailsOnPartiallyUndecodableMap covers the gap the
// all-or-nothing guard left open: a map holding one good authorization beside
// one undecodable entry used to return the single hot key and a nil error, so
// the other member's authorization vanished. Downstream that is the same
// Conway unknown-voter rejection an empty committee causes, just harder to
// see, so any undecodable entry must fail the import.
func TestParseCommitteeVStateFailsOnPartiallyUndecodableMap(t *testing.T) {
	t.Parallel()

	coldGood := toFixed28(bytes.Repeat([]byte{0xa1}, 28))
	coldBad := toFixed28(bytes.Repeat([]byte{0xa2}, 28))
	hot := toFixed28(bytes.Repeat([]byte{0xb1}, 28))

	enc := func(v any) []byte {
		t.Helper()
		b, err := cbor.Encode(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	goodKey := enc([]any{uint64(1), coldGood})
	goodVal := enc(
		[]any{uint64(0), cbor.RawMessage(enc([]any{uint64(1), hot}))},
	)
	badKey := enc([]any{uint64(1), coldBad})

	for name, badVal := range map[string][]byte{
		// A resignation whose payload is not a StrictMaybe Anchor.
		"malformed resignation": enc([]any{uint64(1), []any{uint64(1)}}),
		// An authorization tag the sum type does not define.
		"unknown tag": enc([]any{uint64(2), cbor.RawMessage(goodVal)}),
		// A credential tag outside the defined range.
		"bad credential tag": enc(
			[]any{uint64(0), cbor.RawMessage(enc([]any{uint64(5), hot}))},
		),
	} {
		m := []byte{0xa2}
		m = append(m, goodKey...)
		m = append(m, goodVal...)
		m = append(m, badKey...)
		m = append(m, badVal...)

		hotKeys, resignations, err := parseCommitteeVState(
			[][]byte{m, {0x00}},
		)
		if err == nil {
			t.Fatalf(
				"%s: a map with one undecodable entry must fail the "+
					"import, got %d hot keys and %d resignations",
				name,
				len(hotKeys),
				len(resignations),
			)
		}
		if hotKeys != nil || resignations != nil {
			t.Fatalf(
				"%s: a failed committee parse must not return partial "+
					"results, got %d hot keys and %d resignations",
				name,
				len(hotKeys),
				len(resignations),
			)
		}
	}
}

func TestParseCertStateConwayDRepsWithEmptyDState(t *testing.T) {
	t.Parallel()
	credential, err := cbor.Encode(
		[]any{uint64(0), bytes.Repeat([]byte{0x71}, 28)},
	)
	if err != nil {
		t.Fatal(err)
	}
	state, err := cbor.Encode(
		[]any{uint64(500), nil, uint64(500000000), []any{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	drepMap := append(append([]byte{0xa1}, credential...), state...)
	resignMap := append(append([]byte{0xa1}, credential...), 0xf6)
	poolState := []byte{0x87, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0, 0xa0}
	for _, test := range []struct {
		name  string
		dreps []byte
		count int
	}{
		{"registered DRep", drepMap, 1}, {"resignation is not DRep", []byte{0xa0}, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := parseCertStateConway(
				[][]byte{
					test.dreps,
					{0xa0},
					resignMap,
					poolState,
					{0xa0},
					{0x00},
				},
			)
			if result == nil {
				t.Fatalf("no parsed cert state: %v", err)
			}
			if len(result.DReps) != test.count {
				t.Fatalf("DReps = %d, want %d", len(result.DReps), test.count)
			}
			if len(result.Accounts) != 0 {
				t.Fatalf("unexpected accounts: %#v", result.Accounts)
			}
		})
	}
	dreps, err := parseDRepMap(resignMap)
	if err == nil || len(dreps) != 0 {
		t.Fatalf("malformed DRep accepted: %#v, %v", dreps, err)
	}
}

// A re-registration staged in futurePoolParams must reach the importer with
// the pool it re-registers, and leave the parameters in force untouched.
func TestParsePStateDecodesFuturePoolParams(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	otherHash := bytes.Repeat([]byte{0x21}, 28)
	current := testPoolParams(0x11)
	staged := testPoolParams(0x11)
	staged[4] = []any{
		uint64(0),
		[]any{uint64(0), bytes.Repeat([]byte{0x77}, 28)},
	}

	poolParams := encodeCborMap(
		t,
		poolHash, current,
		otherHash, testPoolParams(0x21),
	)
	future := encodeCborMap(t, poolHash, staged)
	deposits := encodeCborMap(
		t,
		poolHash, testPoolDeposit,
		otherHash, testPoolDeposit,
	)

	pools, _, err := parsePStateWithRetirements(
		encodeTestPState(t, poolParams, future, encodeCborMap(t), deposits),
	)
	require.NoError(t, err)
	require.Len(t, pools, 2)

	got := poolByHash(pools, poolHash)
	require.NotNil(t, got)
	require.Equal(t, bytes.Repeat([]byte{0x13}, 28), got.RewardAccount)
	require.NotNil(t, got.FutureParams)
	require.Equal(t, poolHash, got.FutureParams.PoolKeyHash)
	require.Equal(t, bytes.Repeat([]byte{0x77}, 28), got.FutureParams.RewardAccount)
	require.Equal(t, testPoolDeposit, got.FutureParams.Deposit)
	require.Nil(t, poolByHash(pools, otherHash).FutureParams)
}

// When every pool re-registered the two maps parse to the same number of
// pools, and the staged one can encode larger. poolParams must still win.
func TestParsePStateFuturePoolParamsLargerThanCurrent(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	staged := testPoolParams(0x11)
	staged[5] = []any{
		bytes.Repeat([]byte{0x31}, 28),
		bytes.Repeat([]byte{0x32}, 28),
		bytes.Repeat([]byte{0x33}, 28),
	}

	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(t, poolHash, staged),
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolDeposit),
	))
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.Len(t, pools[0].Owners, 1)
	require.NotNil(t, pools[0].FutureParams)
	require.Len(t, pools[0].FutureParams.Owners, 3)
}

// A staged re-registration with no registered pool cannot be applied, so the
// parse must report it instead of dropping it.
func TestParsePStateRejectsFuturePoolParamsForUnregisteredPool(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	ghostHash := bytes.Repeat([]byte{0x41}, 28)

	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(t, ghostHash, testPoolParams(0x41)),
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolDeposit),
	))
	require.Error(t, err)
	require.Contains(t, err.Error(), "unregistered pool")
	require.Len(t, pools, 1)
	require.Nil(t, pools[0].FutureParams)
}

func TestParsePStateRejectsUndecodableFuturePoolParams(t *testing.T) {
	t.Parallel()
	poolHash := bytes.Repeat([]byte{0x11}, 28)
	malformed := testPoolParams(0x11)
	malformed[5] = []any{[]byte{1}}
	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(t, poolHash, malformed),
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolDeposit),
	))
	require.ErrorContains(t, err, "future pool params")
	require.Len(t, pools, 1)
	require.Nil(t, pools[0].FutureParams)
}

func TestParsePStateDoesNotReplacePartiallyUndecodableCurrentParams(t *testing.T) {
	t.Parallel()
	first := bytes.Repeat([]byte{0x11}, 28)
	second := bytes.Repeat([]byte{0x21}, 28)
	malformed := testPoolParams(0x21)
	malformed[5] = []any{[]byte{1}}
	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, first, testPoolParams(0x11), second, malformed),
		encodeCborMap(t, first, testPoolParams(0x11), second, testPoolParams(0x21)),
		encodeCborMap(t),
		encodeCborMap(t, first, testPoolDeposit, second, testPoolDeposit),
	))
	require.ErrorContains(t, err, "skipped 1 of 2")
	require.ErrorContains(t, err, "unregistered pool")
	require.Len(t, pools, 1)
	require.Equal(t, first, pools[0].PoolKeyHash)
}

func TestParsePStateDoesNotReplaceUndecodableCurrentParams(t *testing.T) {
	t.Parallel()
	poolHash := bytes.Repeat([]byte{0x11}, 28)
	malformed := testPoolParams(0x11)
	malformed[5] = []any{[]byte{1}}
	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, poolHash, malformed),
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolDeposit),
	))
	require.ErrorContains(t, err, "skipped 1 of 1")
	require.ErrorContains(t, err, "unregistered pool")
	require.Empty(t, pools)
}

func TestParsePStateRejectsShortCurrentParamsAfterNonPoolMap(t *testing.T) {
	t.Parallel()
	poolHash := bytes.Repeat([]byte{0x11}, 28)
	pstate, err := cbor.Encode([]any{
		map[uint64]uint64{},
		cbor.RawMessage(encodeCborMap(t, poolHash, []any{uint64(1)})),
		cbor.RawMessage(encodeCborMap(t, poolHash, testPoolParams(0x11))),
		map[uint64]uint64{},
	})
	require.NoError(t, err)
	pools, _, err := parsePStateWithRetirements(pstate)
	require.ErrorContains(t, err, "skipped 1 of 1")
	require.Empty(t, pools)
}

func TestParsePStateRejectsDistributionEntryAsFutureParams(t *testing.T) {
	t.Parallel()
	poolHash := bytes.Repeat([]byte{0x11}, 28)
	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(
			t, poolHash,
			[]any{bytes.Repeat([]byte{0x22}, 32)},
		),
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolDeposit),
	))
	require.ErrorContains(t, err, "future pool params")
	require.Len(t, pools, 1)
	require.Nil(t, pools[0].FutureParams)
}

func TestParsePStateAcceptsSnapshotEntryAsFutureParams(t *testing.T) {
	t.Parallel()
	poolHash := bytes.Repeat([]byte{0x11}, 28)
	vrfHash := bytes.Repeat([]byte{0x22}, 32)
	rewardHash := bytes.Repeat([]byte{0x33}, 28)
	ownerHash := bytes.Repeat([]byte{0x44}, 28)
	snapshotParams := []any{
		uint64(42),
		[]uint64{1, 1},
		[]any{ownerHash},
		uint64(0),
		vrfHash,
		uint64(500_000_000),
		uint64(340_000_000),
		[]uint64{1, 20},
		uint64(0),
		[]any{uint64(0), rewardHash},
	}
	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(t, poolHash, snapshotParams),
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolDeposit),
	))
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.NotNil(t, pools[0].FutureParams)
	require.Equal(t, vrfHash, pools[0].FutureParams.VrfKeyHash)
}

func TestParsePStateRejectsInvalidFutureRewardAccount(t *testing.T) {
	t.Parallel()
	poolHash := bytes.Repeat([]byte{0x11}, 28)
	malformed := testPoolParams(0x11)
	malformed[4] = []byte{0x01}
	pools, _, err := parsePStateWithRetirements(encodeTestPState(
		t,
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(t, poolHash, malformed),
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolDeposit),
	))
	require.ErrorContains(t, err, "future pool params")
	require.Len(t, pools, 1)
	require.Nil(t, pools[0].FutureParams)
}

// The Conway PState layout is not four fields. An empty poolParams map with a
// populated futurePoolParams map must still fail: a staged entry has no pool
// to re-register.
func TestParsePStateConwayRejectsFutureParamsWithoutCurrentPool(
	t *testing.T,
) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	emptyMap := encodeCborMap(t)
	pstate, err := cbor.Encode([]any{
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(encodeCborMap(t, poolHash, testPoolParams(0x11))),
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(emptyMap),
	})
	require.NoError(t, err)

	pools, _, err := parsePStateConwayWithRetirements(pstate)
	require.ErrorContains(t, err, "future pool params")
	require.Empty(t, pools)
}

// futurePoolParams values carry the operator; psStakePools values do not.
func testFuturePoolParams(poolHash []byte, seed byte) []any {
	return append([]any{poolHash}, testPoolParams(seed)...)
}

func encodeRealPState(t *testing.T, vrf, pools, future, retiring []byte) []byte {
	t.Helper()
	pstate, err := cbor.Encode([]any{
		cbor.RawMessage(vrf),
		cbor.RawMessage(pools),
		cbor.RawMessage(future),
		cbor.RawMessage(retiring),
	})
	require.NoError(t, err)
	return pstate
}

// The ledger's four-field PState is [psVRFKeyHashes, psStakePools,
// psFutureStakePoolParams, psRetiring]. A staged entry with no current pool
// must fail in either position the staged map can take.
func TestParsePStateRejectsStagedParamsWithoutCurrentPoolInFourFieldLayouts(
	t *testing.T,
) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	empty := encodeCborMap(t)
	future := encodeCborMap(t, poolHash, testFuturePoolParams(poolHash, 0x11))

	for name, pstate := range map[string][]byte{
		"staged at index 1": encodeRealPState(t, empty, future, empty, empty),
		"staged at index 2": encodeRealPState(t, empty, empty, future, empty),
		"older layout, staged at index 1": encodeTestPState(
			t, empty, future, empty, empty,
		),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pools, _, err := parsePStateWithRetirements(pstate)
			require.ErrorContains(t, err, "future pool params")
			require.Empty(t, pools)
		})
	}
}

// The same layout with a current pool imports it and stages the update.
func TestParsePStateDecodesStagedParamsInRealFourFieldLayout(t *testing.T) {
	t.Parallel()

	poolHash := bytes.Repeat([]byte{0x11}, 28)
	staged := testFuturePoolParams(poolHash, 0x11)
	staged[5] = []any{
		uint64(0),
		[]any{uint64(0), bytes.Repeat([]byte{0x77}, 28)},
	}

	pools, _, err := parsePStateWithRetirements(encodeRealPState(
		t,
		encodeCborMap(t),
		encodeCborMap(t, poolHash, testPoolParams(0x11)),
		encodeCborMap(t, poolHash, staged),
		encodeCborMap(t),
	))
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.Equal(t, bytes.Repeat([]byte{0x13}, 28), pools[0].RewardAccount)
	require.NotNil(t, pools[0].FutureParams)
	require.Equal(
		t,
		bytes.Repeat([]byte{0x77}, 28),
		pools[0].FutureParams.RewardAccount,
	)
}
