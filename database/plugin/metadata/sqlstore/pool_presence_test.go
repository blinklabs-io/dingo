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

package sqlstore

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestPoolRegistrationKeepsRelayPortAndMetadataPresence pins that a stored
// registration keeps a relay port 0 apart from an absent port, and metadata
// with an empty URL and an empty hash apart from absent metadata, through the
// certificate and the import write paths, both registration loaders and the
// active-relay reader. The ledger allows both (conway.cddl port = uint .le
// 65535 inside port / nil; pool_metadata = [url, bytes] with url
// text .size (0 .. 128)).
func TestPoolRegistrationKeepsRelayPortAndMetadataPresence(t *testing.T) {
	t.Parallel()
	zero := uint32(0)
	hostname := "relay.example"
	emptyMetadata := &lcommon.PoolMetadata{Hash: lcommon.PoolMetadataHash{}}
	for _, path := range []string{"certificate", "import"} {
		for _, port := range []*uint32{&zero, nil} {
			for _, metadata := range []*lcommon.PoolMetadata{emptyMetadata, nil} {
				name := fmt.Sprintf(
					"%s/port=%t/metadata=%t", path, port != nil, metadata != nil,
				)
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					store := newManagementTestStore(t)
					pkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(
						bytes.Repeat([]byte{0x61}, 28),
					))
					cert := &lcommon.PoolRegistrationCertificate{
						CertType: uint(lcommon.CertificateTypePoolRegistration),
						Operator: pkh,
						VrfKeyHash: lcommon.VrfKeyHash(lcommon.NewBlake2b256(
							bytes.Repeat([]byte{0x62}, 32),
						)),
						Pledge: 1,
						Cost:   2,
						Margin: cbor.Rat{Rat: big.NewRat(1, 2)},
						RewardAccount: lcommon.AddrKeyHash(lcommon.NewBlake2b224(
							bytes.Repeat([]byte{0x63}, 28),
						)),
						Relays: []lcommon.PoolRelay{{
							Type:     lcommon.PoolRelayTypeSingleHostName,
							Port:     port,
							Hostname: &hostname,
						}},
						PoolMetadata: metadata,
					}
					switch path {
					case "certificate":
						_, err := applyPoolRegistrationCertificate(
							context.Background(), store.writeDB, cert, 0,
							poolCertPosition{slot: 10}, nil,
						)
						require.NoError(t, err)
					case "import":
						reg, err := models.PoolRegistrationFromCertificate(cert, 10)
						require.NoError(t, err)
						require.NoError(t, store.ImportPool(
							&models.Pool{
								PoolKeyHash: pkh[:],
								VrfKeyHash:  cert.VrfKeyHash[:],
							},
							&reg, nil,
						))
					}
					check := func(reg models.PoolRegistration) {
						t.Helper()
						require.NotNil(t, reg.MetadataPresent)
						require.Equal(t, metadata != nil, reg.HasMetadata())
						require.Len(t, reg.Relays, 1)
						require.NotNil(t, reg.Relays[0].PortPresent)
						require.Equal(t, port != nil, reg.Relays[0].HasPort())
					}
					pool, err := store.GetPool(pkh, true, nil)
					require.NoError(t, err)
					require.NotNil(t, pool)
					require.Len(t, pool.Registration, 1)
					check(pool.Registration[0])
					regs, err := store.GetPoolRegistrationsEffectiveForEpoch(
						[]lcommon.PoolKeyHash{pkh}, 1000, 0, 1<<62, nil,
					)
					require.NoError(t, err)
					require.Len(t, regs, 1)
					check(regs[0])
					// GetPoolRegistrations rebuilds the certificate the
					// ledger reads, so it has to state the same port,
					// relay constructor and metadata the certificate did.
					certs, err := store.GetPoolRegistrations(pkh, nil)
					require.NoError(t, err)
					require.Len(t, certs, 1)
					require.Len(t, certs[0].Relays, 1)
					relay := certs[0].Relays[0]
					require.Equal(t, lcommon.PoolRelayTypeSingleHostName, relay.Type)
					require.Equal(t, port, relay.Port)
					require.NotNil(t, relay.Hostname)
					require.Equal(t, hostname, *relay.Hostname)
					require.Equal(t, metadata != nil, certs[0].PoolMetadata != nil)
					if certs[0].PoolMetadata != nil {
						require.Empty(t, certs[0].PoolMetadata.Url)
						require.Empty(t, certs[0].PoolMetadata.Hash)
					}
					// GetActivePoolRelays feeds ledger peer discovery, which
					// classes a relay with no port as MultiHostName, so it
					// has to carry the port presence too.
					require.NoError(t, store.SetEpoch(
						0, 0, nil, nil, nil, nil, 6, 1, 1000, nil,
					))
					require.NoError(t, store.SetTip(ochainsync.Tip{
						Point: ocommon.NewPoint(20, make([]byte, 32)),
					}, nil))
					active, err := store.GetActivePoolRelays(nil)
					require.NoError(t, err)
					require.Len(t, active, 1)
					require.NotNil(t, active[0].PortPresent)
					require.Equal(t, port != nil, active[0].HasPort())
				})
			}
		}
	}
}

// TestPoolRegistrationReadsLegacyRowsWithoutPresence pins that rows written
// before the presence migration, with NULL flags, read back as unknown and
// infer the presence from the stored values as before.
func TestPoolRegistrationReadsLegacyRowsWithoutPresence(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	pkh := lcommon.PoolKeyHash{0x61}
	_, err := store.writeDB.Exec(
		`INSERT INTO pool (id,pool_key_hash) VALUES (1,?)`, pkh.Bytes(),
	)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(
		`INSERT INTO pool_registration (id,pool_id,pool_key_hash,certificate_id,added_slot,registration_index,vrf_key_hash,reward_account,margin,metadata_url,metadata_hash) VALUES (1,1,?,0,10,0,zeroblob(32),zeroblob(28),'1/2','',X'')`,
		pkh.Bytes(),
	)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(
		`INSERT INTO pool_registration_relay (relay_type,hostname,pool_registration_id,pool_id,port) VALUES (1,'a.example',1,1,3001), (2,'b.example',1,1,0)`,
	)
	require.NoError(t, err)

	pool, err := store.GetPool(pkh, true, nil)
	require.NoError(t, err)
	require.NotNil(t, pool)
	require.Len(t, pool.Registration, 1)
	reg := pool.Registration[0]
	require.Nil(t, reg.MetadataPresent)
	require.False(t, reg.HasMetadata())
	require.Len(t, reg.Relays, 2)
	// The single-registration relay loader has no ORDER BY, so match the
	// relays by port rather than by position.
	seenWithPort, seenWithoutPort := false, false
	for _, relay := range reg.Relays {
		require.Nil(t, relay.PortPresent)
		switch relay.Port {
		case 3001:
			require.True(t, relay.HasPort())
			seenWithPort = true
		case 0:
			require.False(t, relay.HasPort())
			seenWithoutPort = true
		default:
			require.Failf(t, "unexpected relay port", "got %d", relay.Port)
		}
	}
	require.True(t, seenWithPort)
	require.True(t, seenWithoutPort)

	// GetPoolRegistrations rebuilds the certificate from the same inference:
	// no metadata for an empty URL and hash, the stored relay types, and a
	// port only where it is non-zero.
	certs, err := store.GetPoolRegistrations(pkh, nil)
	require.NoError(t, err)
	require.Len(t, certs, 1)
	require.Nil(t, certs[0].PoolMetadata)
	require.Len(t, certs[0].Relays, 2)
	for _, relay := range certs[0].Relays {
		switch relay.Type {
		case lcommon.PoolRelayTypeSingleHostName:
			require.NotNil(t, relay.Port)
			require.Equal(t, uint32(3001), *relay.Port)
		case lcommon.PoolRelayTypeMultiHostName:
			require.Nil(t, relay.Port)
		default:
			require.Failf(t, "unexpected relay type", "got %d", relay.Type)
		}
	}

	// A legacy row with a hash and an empty URL had metadata, as only
	// present metadata was stored, and the ledger allows an empty URL.
	_, err = store.writeDB.Exec(
		`UPDATE pool_registration SET metadata_hash = X'01' WHERE id = 1`,
	)
	require.NoError(t, err)
	certs, err = store.GetPoolRegistrations(pkh, nil)
	require.NoError(t, err)
	require.Len(t, certs, 1)
	require.NotNil(t, certs[0].PoolMetadata)
	require.Empty(t, certs[0].PoolMetadata.Url)
	require.Equal(t, []byte{0x01}, []byte(certs[0].PoolMetadata.Hash))
}

// TestPoolRegistrationRebuildsUntypedLegacyHostnameRelays pins the relay a
// row written before the relay-type migration (relay_type NULL, no backfill)
// rebuilds to: a hostname with a port is a SingleHostName, one without is a
// MultiHostName, which never carries a port (conway.cddl multi_host_name =
// (2, dns_name)). A SingleHostName registered with a null port wrote the same
// row, so the registration's presence reads as unknown.
func TestPoolRegistrationRebuildsUntypedLegacyHostnameRelays(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	pkh := lcommon.PoolKeyHash{0x64}
	_, err := store.writeDB.Exec(
		`INSERT INTO pool (id,pool_key_hash) VALUES (1,?)`, pkh.Bytes(),
	)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(
		`INSERT INTO pool_registration (id,pool_id,pool_key_hash,certificate_id,added_slot,registration_index,vrf_key_hash,reward_account,margin,metadata_url,metadata_hash) VALUES (1,1,?,0,10,0,zeroblob(32),zeroblob(28),'1/2','u',X'')`,
		pkh.Bytes(),
	)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(
		`INSERT INTO pool_registration_relay (relay_type,hostname,pool_registration_id,pool_id,port) VALUES (NULL,'a.example',1,1,3001), (NULL,'b.example',1,1,0)`,
	)
	require.NoError(t, err)

	pool, err := store.GetPool(pkh, true, nil)
	require.NoError(t, err)
	require.NotNil(t, pool)
	require.Len(t, pool.Registration, 1)
	require.False(t, pool.Registration[0].PresenceKnown())

	certs, err := store.GetPoolRegistrations(pkh, nil)
	require.NoError(t, err)
	require.Len(t, certs, 1)
	require.Len(t, certs[0].Relays, 2)
	for _, relay := range certs[0].Relays {
		require.NotNil(t, relay.Hostname)
		switch *relay.Hostname {
		case "a.example":
			require.Equal(t, lcommon.PoolRelayTypeSingleHostName, relay.Type)
			require.NotNil(t, relay.Port)
			require.Equal(t, uint32(3001), *relay.Port)
		case "b.example":
			require.Equal(t, lcommon.PoolRelayTypeMultiHostName, relay.Type)
			require.Nil(t, relay.Port)
		default:
			require.Failf(t, "unexpected relay", "got %q", *relay.Hostname)
		}
	}
}

// TestPoolRegistrationReplayRecordsPresenceOnLegacyRow pins that writing a
// registration again, by import or by certificate replay, over a row written
// before the presence migration records the now-known metadata presence on
// it, as the relays are rewritten with theirs, and that it never changes a
// presence already recorded.
func TestPoolRegistrationReplayRecordsPresenceOnLegacyRow(t *testing.T) {
	t.Parallel()
	hostname := "relay.example"
	for _, path := range []string{"certificate", "import"} {
		for _, stored := range []string{"NULL", "0"} {
			t.Run(fmt.Sprintf("%s/stored=%s", path, stored), func(t *testing.T) {
				t.Parallel()
				store := newManagementTestStore(t)
				pkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(
					bytes.Repeat([]byte{0x71}, 28),
				))
				cert := &lcommon.PoolRegistrationCertificate{
					CertType: uint(lcommon.CertificateTypePoolRegistration),
					Operator: pkh,
					VrfKeyHash: lcommon.VrfKeyHash(lcommon.NewBlake2b256(
						bytes.Repeat([]byte{0x72}, 32),
					)),
					Pledge: 1,
					Cost:   2,
					Margin: cbor.Rat{Rat: big.NewRat(1, 2)},
					RewardAccount: lcommon.AddrKeyHash(lcommon.NewBlake2b224(
						bytes.Repeat([]byte{0x73}, 28),
					)),
					Relays: []lcommon.PoolRelay{{
						Type:     lcommon.PoolRelayTypeSingleHostName,
						Hostname: &hostname,
					}},
					PoolMetadata: &lcommon.PoolMetadata{
						Hash: lcommon.PoolMetadataHash{},
					},
				}
				_, err := store.writeDB.Exec(
					`INSERT INTO pool (id,pool_key_hash) VALUES (1,?)`, pkh.Bytes(),
				)
				require.NoError(t, err)
				_, err = store.writeDB.Exec(
					`INSERT INTO pool_registration (id,pool_id,pool_key_hash,certificate_id,added_slot,registration_index,vrf_key_hash,reward_account,margin,metadata_url,metadata_hash,metadata_present) VALUES (1,1,?,0,10,0,?,?,'1/2','',X'',`+stored+`)`,
					pkh.Bytes(), cert.VrfKeyHash[:], cert.RewardAccount[:],
				)
				require.NoError(t, err)
				switch path {
				case "certificate":
					_, err := applyPoolRegistrationCertificate(
						context.Background(), store.writeDB, cert, 0,
						poolCertPosition{slot: 10}, nil,
					)
					require.NoError(t, err)
				case "import":
					reg, err := models.PoolRegistrationFromCertificate(cert, 10)
					require.NoError(t, err)
					require.NoError(t, store.ImportPool(
						&models.Pool{
							PoolKeyHash: pkh[:],
							VrfKeyHash:  cert.VrfKeyHash[:],
						},
						&reg, nil,
					))
				}
				pool, err := store.GetPool(pkh, true, nil)
				require.NoError(t, err)
				require.NotNil(t, pool)
				require.Len(t, pool.Registration, 1)
				reg := pool.Registration[0]
				require.Equal(t, uint(1), reg.ID, "the existing row is reused")
				require.NotNil(t, reg.MetadataPresent)
				require.Equal(t, stored == "NULL", *reg.MetadataPresent,
					"a NULL flag takes the replayed presence; a recorded one stays")
				require.Len(t, reg.Relays, 1)
				require.NotNil(t, reg.Relays[0].PortPresent)
			})
		}
	}
}

// TestPoolRegistrationKeepsEmptyNameRelayHostname pins that a single-host-name
// or multi-host-name relay whose hostname is empty (the ledger allows
// dns_name = tstr .size (0 .. 128)) is rebuilt by GetPoolRegistrations with
// its relay type, an empty non-nil hostname and its port presence, instead of
// being treated as an address-less relay.
func TestPoolRegistrationKeepsEmptyNameRelayHostname(t *testing.T) {
	t.Parallel()
	port := uint32(3001)
	zero := uint32(0)
	cases := []struct {
		name  string
		typ   int
		port  *uint32
		wantT int
	}{
		{"single/port", lcommon.PoolRelayTypeSingleHostName, &port, lcommon.PoolRelayTypeSingleHostName},
		{"single/port0", lcommon.PoolRelayTypeSingleHostName, &zero, lcommon.PoolRelayTypeSingleHostName},
		{"single/noport", lcommon.PoolRelayTypeSingleHostName, nil, lcommon.PoolRelayTypeSingleHostName},
		{"multi", lcommon.PoolRelayTypeMultiHostName, nil, lcommon.PoolRelayTypeMultiHostName},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := newManagementTestStore(t)
			pkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(
				bytes.Repeat([]byte{0x71}, 28),
			))
			empty := ""
			cert := &lcommon.PoolRegistrationCertificate{
				CertType: uint(lcommon.CertificateTypePoolRegistration),
				Operator: pkh,
				VrfKeyHash: lcommon.VrfKeyHash(lcommon.NewBlake2b256(
					bytes.Repeat([]byte{0x72}, 32),
				)),
				Pledge: 1,
				Cost:   2,
				Margin: cbor.Rat{Rat: big.NewRat(1, 2)},
				RewardAccount: lcommon.AddrKeyHash(lcommon.NewBlake2b224(
					bytes.Repeat([]byte{0x73}, 28),
				)),
				Relays: []lcommon.PoolRelay{{
					Type:     tc.typ,
					Port:     tc.port,
					Hostname: &empty,
				}},
			}
			_, err := applyPoolRegistrationCertificate(
				context.Background(), store.writeDB, cert, 0,
				poolCertPosition{slot: 10}, nil,
			)
			require.NoError(t, err)
			certs, err := store.GetPoolRegistrations(pkh, nil)
			require.NoError(t, err)
			require.Len(t, certs, 1)
			require.Len(t, certs[0].Relays, 1)
			relay := certs[0].Relays[0]
			require.Equal(t, tc.wantT, relay.Type)
			require.NotNil(t, relay.Hostname)
			require.Empty(t, *relay.Hostname)
			require.Equal(t, tc.port, relay.Port)
			require.Nil(t, relay.Ipv4)
			require.Nil(t, relay.Ipv6)
		})
	}
}
