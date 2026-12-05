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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// TestPoolRegistrationCertificateKeepsUntypedNamePortZero pins that a stored
// name relay without a relay type, whose port is present and 0, is rebuilt
// as a single-host name relay with port 0, not as a multi-host name relay.
func TestPoolRegistrationCertificateKeepsUntypedNamePortZero(t *testing.T) {
	t.Parallel()
	present, absent := true, false
	pool := &models.Pool{PoolKeyHash: make([]byte, 28)}
	reg := &models.PoolRegistration{
		VrfKeyHash:    make([]byte, 32),
		RewardAccount: make([]byte, 28),
		Relays: []models.PoolRegistrationRelay{
			{Hostname: "relay.example", PortPresent: &present},
			{Hostname: "relay.example", PortPresent: &absent},
		},
	}
	cert, err := poolRegistrationCertificate(pool, reg)
	require.NoError(t, err)
	require.Len(t, cert.Relays, 2)
	require.Equal(t, lcommon.PoolRelayTypeSingleHostName, cert.Relays[0].Type)
	require.NotNil(t, cert.Relays[0].Port)
	require.Zero(t, *cert.Relays[0].Port)
	require.Equal(t, lcommon.PoolRelayTypeMultiHostName, cert.Relays[1].Type)
	require.Nil(t, cert.Relays[1].Port)
}

// TestSamePoolRelaysComparesPortPresence pins that a relay with port 0 and
// one without a port are different relays.
func TestSamePoolRelaysComparesPortPresence(t *testing.T) {
	t.Parallel()
	present, absent := true, false
	relayType := lcommon.PoolRelayTypeSingleHostName
	withPort := []models.PoolRegistrationRelay{
		{Type: &relayType, Hostname: "relay.example", PortPresent: &present},
	}
	withoutPort := []models.PoolRegistrationRelay{
		{Type: &relayType, Hostname: "relay.example", PortPresent: &absent},
	}
	require.True(t, samePoolRelays(withPort, withPort))
	require.False(t, samePoolRelays(withPort, withoutPort))
}

// TestSamePoolRegistrationComparesMetadataPresence pins that metadata with
// an empty URL and an empty hash and absent metadata are different
// parameters.
func TestSamePoolRegistrationComparesMetadataPresence(t *testing.T) {
	t.Parallel()
	present, absent := true, false
	withMetadata := &models.PoolRegistration{MetadataPresent: &present}
	withoutMetadata := &models.PoolRegistration{MetadataPresent: &absent}
	require.True(t, samePoolRegistration(withMetadata, withMetadata))
	require.False(t, samePoolRegistration(withMetadata, withoutMetadata))
}
