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

package utxoset

import (
	"bytes"
	"math/big"
	"net"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func memoTestRegistration(pool []byte, n uint64) *models.PoolRegistration {
	ip := net.ParseIP("192.0.2.1").To4()
	relayType := 0
	epoch := n
	return &models.PoolRegistration{
		PoolKeyHash:   bytes.Clone(pool),
		VrfKeyHash:    bytes.Repeat([]byte{byte(n)}, 32),
		RewardAccount: bytes.Repeat([]byte{2}, 28),
		MetadataUrl:   "https://example.com/pool.json",
		MetadataHash:  bytes.Repeat([]byte{3}, 32),
		Pledge:        types.Uint64(n),
		Cost:          340_000_000,
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		Owners: []models.PoolRegistrationOwner{
			{KeyHash: bytes.Repeat([]byte{4}, 28)},
		},
		Relays: []models.PoolRegistrationRelay{
			{Type: &relayType, Port: 3001, Ipv4: &ip},
		},
		LeiosKeyPublic:            bytes.Repeat([]byte{5}, 96),
		LeiosKeyPossessionProof:   bytes.Repeat([]byte{6}, 48),
		LeiosKeyRegistrationEpoch: &epoch,
	}
}

// applyPoolBlock applies, as the block at slot, n registrations of pool
// starting at tag.
func applyPoolBlock(
	t *testing.T,
	s *Set,
	pool []byte,
	slot, tag uint64,
	n int,
) {
	t.Helper()
	var evs []ledger.PoolEventChange
	for i := range n {
		evs = append(evs, ledger.PoolEventChange{Pool: pool, Event: ledger.PoolEvent{
			Slot:         slot,
			Position:     ledger.PoolEventPosition(uint32(i), 0),    //nolint:gosec // a small test index
			Registration: memoTestRegistration(pool, tag+uint64(i)), //nolint:gosec // i >= 0
		}})
	}
	tip := ocommon.NewPoint(slot, bytes.Repeat([]byte{byte(slot)}, 32))
	require.NoError(t, s.ApplyLedgerChanges(&tip, ledger.LedgerChanges{PoolEvents: evs}))
}

// decodedAlone is pool's history as a set without the memo decodes it.
func decodedAlone(t *testing.T, s *Set, pool []byte) []ledger.PoolEvent {
	t.Helper()
	events, err := (&Set{store: s.store}).PoolHistory(pool)
	require.NoError(t, err)
	return events
}

// TestPoolHistoryReusesDecodedRows requires a second read of a pool's
// history to reuse the rows the first read decoded, as one Musashi pool's
// 3011 re-registrations were decoded again on each of the several reads per
// transaction, and a caller that changes an event it was returned not to
// change what a later read returns.
func TestPoolHistoryReusesDecodedRows(t *testing.T) {
	t.Parallel()
	s, err := Open(Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	pool := bytes.Repeat([]byte{9}, 28)
	for b := range uint64(4) {
		applyPoolBlock(t, s, pool, 1000+b, b*25, 25)
	}

	first, err := s.PoolHistory(pool)
	require.NoError(t, err)
	require.Len(t, first, 100)
	rows := s.poolMemo.get(pool)
	require.Len(t, rows, 100)

	second, err := s.PoolHistory(pool)
	require.NoError(t, err)
	require.Equal(t, first, second)
	again := s.poolMemo.get(pool)
	require.Len(t, again, 100)
	for i := range rows {
		require.Same(t, rows[i].event.Registration, again[i].event.Registration,
			"row %d is reused, not decoded again", i)
	}

	second[0].Registration.VrfKeyHash[0] ^= 0xff
	second[0].Registration.Margin.Rat.SetInt64(7)
	(*second[0].Registration.Relays[0].Ipv4)[0] ^= 0xff
	*second[0].Registration.LeiosKeyRegistrationEpoch = 99
	second[0].Registration.Owners[0].KeyHash[0] ^= 0xff
	third, err := s.PoolHistory(pool)
	require.NoError(t, err)
	require.Equal(t, first, third, "the memo does not share the returned events")
	require.Equal(t, decodedAlone(t, s, pool), third)
}

// TestPoolHistoryMemoFollowsTheStore requires a read after the set adds,
// rolls back and replaces a pool's rows to return what the store holds.
func TestPoolHistoryMemoFollowsTheStore(t *testing.T) {
	t.Parallel()
	s, err := Open(Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	pool := bytes.Repeat([]byte{9}, 28)
	other := bytes.Repeat([]byte{8}, 28)
	applyPoolBlock(t, s, pool, 1000, 0, 10)
	applyPoolBlock(t, s, other, 1001, 0, 3)
	applyPoolBlock(t, s, pool, 1002, 10, 10)
	check := func(want int) {
		t.Helper()
		for _, p := range [][]byte{pool, other} {
			got, err := s.PoolHistory(p)
			require.NoError(t, err)
			require.Equal(t, decodedAlone(t, s, p), got)
		}
		got, err := s.PoolHistory(pool)
		require.NoError(t, err)
		require.Len(t, got, want)
	}
	check(20)

	applyPoolBlock(t, s, pool, 1003, 20, 5)
	check(25)

	_, err = s.RollbackUtxoSet(ocommon.NewPoint(1001, bytes.Repeat([]byte{byte(1001 % 256)}, 32)))
	require.NoError(t, err)
	check(10)

	// The rolled-back slot again, with other registrations at its rows.
	applyPoolBlock(t, s, pool, 1002, 500, 4)
	check(14)
	got, err := s.PoolHistory(pool)
	require.NoError(t, err)
	require.Equal(t, types.Uint64(500), got[10].Registration.Pledge)
}
