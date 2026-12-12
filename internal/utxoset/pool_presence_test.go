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
	"fmt"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// presencePoolRegistration is a registration whose relay port is port and
// whose metadata is metadata, as a certificate states them.
func presencePoolRegistration(
	t *testing.T,
	pool []byte,
	slot uint64,
	port *uint32,
	metadata *lcommon.PoolMetadata,
) *models.PoolRegistration {
	t.Helper()
	hostname := "relay.example"
	cert := &lcommon.PoolRegistrationCertificate{
		Operator:      lcommon.PoolKeyHash(lcommon.NewBlake2b224(pool)),
		VrfKeyHash:    lcommon.VrfKeyHash(lcommon.NewBlake2b256(bytes.Repeat([]byte{0x02}, 32))),
		Pledge:        1,
		Cost:          2,
		Margin:        cbor.Rat{Rat: big.NewRat(1, 2)},
		RewardAccount: lcommon.AddrKeyHash(lcommon.NewBlake2b224(bytes.Repeat([]byte{0x03}, 28))),
		Relays: []lcommon.PoolRelay{{
			Type:     lcommon.PoolRelayTypeSingleHostName,
			Port:     port,
			Hostname: &hostname,
		}},
		PoolMetadata: metadata,
	}
	reg, err := models.PoolRegistrationFromCertificate(cert, slot)
	require.NoError(t, err)
	return ledger.CleanPoolRegistration(&reg)
}

// TestPoolStateKeepsRelayPortAndMetadataPresence pins that the live set's pool
// state and pool history keep a relay port 0 apart from an absent port, and
// metadata with an empty URL and an empty hash apart from absent metadata.
// The ledger allows both (conway.cddl port = uint .le 65535 inside port / nil;
// pool_metadata = [url, bytes] with url text .size (0 .. 128)).
func TestPoolStateKeepsRelayPortAndMetadataPresence(t *testing.T) {
	t.Parallel()
	zero := uint32(0)
	emptyMetadata := &lcommon.PoolMetadata{Hash: lcommon.PoolMetadataHash{}}
	for _, port := range []*uint32{&zero, nil} {
		for _, metadata := range []*lcommon.PoolMetadata{emptyMetadata, nil} {
			name := fmt.Sprintf("port=%t/metadata=%t", port != nil, metadata != nil)
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				set, err := Open(Config{Dir: t.TempDir()})
				require.NoError(t, err)
				t.Cleanup(func() { _ = set.Close() })
				pool := bytes.Repeat([]byte{0x11}, 28)
				reg := presencePoolRegistration(t, pool, 10, port, metadata)
				point := ocommon.NewPoint(10, bytes.Repeat([]byte{10}, 32))
				require.NoError(t, set.ApplyLedgerChanges(&point, ledger.LedgerChanges{
					Pools: []ledger.PoolChange{{
						Slot:  10,
						State: ledger.PoolState{Pool: pool, Params: reg},
					}},
					PoolEvents: []ledger.PoolEventChange{{
						Pool: pool,
						Event: ledger.PoolEvent{
							Slot:         10,
							Position:     ledger.PoolEventPosition(0, 0),
							Registration: reg,
						},
					}},
				}))
				checkReg := func(r *models.PoolRegistration) {
					t.Helper()
					require.NotNil(t, r)
					require.NotNil(t, r.MetadataPresent)
					require.Equal(t, metadata != nil, r.HasMetadata())
					require.Len(t, r.Relays, 1)
					require.NotNil(t, r.Relays[0].PortPresent)
					require.Equal(t, port != nil, r.Relays[0].HasPort())
				}
				// The first read decodes the history rows; the second is
				// served from the history memo's copies.
				for range 2 {
					events, err := set.PoolHistory(pool)
					require.NoError(t, err)
					require.Len(t, events, 1)
					checkReg(events[0].Registration)
				}
				check := func(state *ledger.PoolState) {
					t.Helper()
					require.NotNil(t, state)
					checkReg(state.Params)
				}
				state, err := set.PoolState(pool)
				require.NoError(t, err)
				check(state)
				state, err = set.PoolStateAt(pool, 10)
				require.NoError(t, err)
				check(state)
			})
		}
	}
}

type presenceLegacyPoolRelayEnc struct {
	cbor.StructAsArray
	Type     int64
	Hostname string
	Port     uint64
	Ipv4     []byte
	Ipv6     []byte
}

type presenceLegacyPoolRegEnc struct {
	cbor.StructAsArray
	Vrf             []byte
	Reward          []byte
	RewardTag       uint8
	MetadataURL     string
	MetadataHash    []byte
	LeiosPublic     []byte
	LeiosProof      []byte
	Owners          [][]byte
	Relays          []presenceLegacyPoolRelayEnc
	Pledge          uint64
	Cost            uint64
	Margin          string
	AddedSlot       uint64
	LeiosKeyEpochs  []uint64
	LeiosAgeUnknown bool
}

type presenceLegacyPoolStateEnc struct {
	cbor.StructAsArray
	Params      []presenceLegacyPoolRegEnc
	Future      []presenceLegacyPoolRegEnc
	Retiring    []uint64
	DepositHeld []uint64
}

// TestPoolStateDecodesRecordWithoutPresence decodes a pool state written
// before the presence fields: 15-field registrations with 5-field relays. The
// presence is unknown and inferred from the values, as before.
func TestPoolStateDecodesRecordWithoutPresence(t *testing.T) {
	t.Parallel()
	pool := bytes.Repeat([]byte{0x44}, 28)
	value, err := cbor.Encode(&presenceLegacyPoolStateEnc{
		Params: []presenceLegacyPoolRegEnc{{
			Vrf:          bytes.Repeat([]byte{0x55}, 32),
			MetadataURL:  "https://example.com/p.json",
			MetadataHash: bytes.Repeat([]byte{0x66}, 32),
			Relays: []presenceLegacyPoolRelayEnc{
				{Type: 1, Hostname: "a.example", Port: 3001},
				{Type: 2, Hostname: "b.example"},
			},
			AddedSlot: 9,
		}},
		Future: []presenceLegacyPoolRegEnc{{AddedSlot: 12}},
	})
	require.NoError(t, err)

	state, err := decodePoolState(pool, value)
	require.NoError(t, err)
	require.Nil(t, state.Params.MetadataPresent)
	require.True(t, state.Params.HasMetadata())
	require.Len(t, state.Params.Relays, 2)
	require.Nil(t, state.Params.Relays[0].PortPresent)
	require.True(t, state.Params.Relays[0].HasPort())
	require.Equal(t, uint(3001), state.Params.Relays[0].Port)
	require.Nil(t, state.Params.Relays[1].PortPresent)
	require.False(t, state.Params.Relays[1].HasPort())
	require.NotNil(t, state.Future)
	require.Nil(t, state.Future.MetadataPresent)
	require.False(t, state.Future.HasMetadata())
}

// TestClonePoolRegistrationCopiesPresence pins that the history memo's copy
// keeps the presence flags and shares no pointer with the original.
func TestClonePoolRegistrationCopiesPresence(t *testing.T) {
	t.Parallel()
	zero := uint32(0)
	reg := presencePoolRegistration(
		t, bytes.Repeat([]byte{0x11}, 28), 10, &zero,
		&lcommon.PoolMetadata{Hash: lcommon.PoolMetadataHash{}},
	)
	clone := clonePoolRegistration(reg)
	require.True(t, clone.HasMetadata())
	require.True(t, clone.Relays[0].HasPort())
	*reg.MetadataPresent = false
	*reg.Relays[0].PortPresent = false
	require.True(t, clone.HasMetadata())
	require.True(t, clone.Relays[0].HasPort())
}
