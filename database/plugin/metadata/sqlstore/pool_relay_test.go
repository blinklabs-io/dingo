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
	"math/big"
	"net"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGetPoolRegistrationsKeepsStoredRelayType covers relays whose fields
// alone do not name their constructor: a SingleHostName registered without a
// port has the same fields as a MultiHostName, so the certificate must be
// rebuilt from the stored relay type.
func TestGetPoolRegistrationsKeepsStoredRelayType(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	poolKey := make([]byte, lcommon.Blake2b224Size)
	poolKey[0] = 1
	vrfKey := make([]byte, lcommon.Blake2b256Size)
	vrfKey[0] = 2
	rewardAccount := make([]byte, lcommon.Blake2b224Size)
	rewardAccount[0] = 3
	relayType := func(v int) *int { return &v }
	ipv4 := net.ParseIP("10.0.0.1").To4()
	relays := []models.PoolRegistrationRelay{
		{
			Type:     relayType(lcommon.PoolRelayTypeSingleHostName),
			Hostname: "single.example",
		},
		{
			Type:     relayType(lcommon.PoolRelayTypeSingleHostName),
			Hostname: "single-port.example",
			Port:     3001,
		},
		{
			Type:     relayType(lcommon.PoolRelayTypeMultiHostName),
			Hostname: "multi.example",
		},
		{
			Type: relayType(lcommon.PoolRelayTypeSingleHostAddress),
			Ipv4: &ipv4,
		},
	}
	require.NoError(t, store.ImportPool(
		&models.Pool{
			PoolKeyHash:   poolKey,
			VrfKeyHash:    vrfKey,
			RewardAccount: rewardAccount,
		},
		&models.PoolRegistration{
			PoolKeyHash:   poolKey,
			VrfKeyHash:    vrfKey,
			RewardAccount: rewardAccount,
			Margin:        &dbtypes.Rat{Rat: big.NewRat(1, 10)},
			AddedSlot:     1,
			Relays:        relays,
		},
		nil,
	))

	certs, err := store.GetPoolRegistrations(
		lcommon.NewBlake2b224(poolKey),
		nil,
	)
	require.NoError(t, err)
	require.Len(t, certs, 1)
	got := certs[0].Relays
	require.Len(t, got, len(relays))
	byHost := make(map[string]lcommon.PoolRelay, len(got))
	for _, relay := range got {
		if relay.Hostname != nil {
			byHost[*relay.Hostname] = relay
		} else {
			byHost[""] = relay
		}
	}
	single := byHost["single.example"]
	assert.Equal(t, lcommon.PoolRelayTypeSingleHostName, single.Type)
	assert.Nil(t, single.Port)
	singlePort := byHost["single-port.example"]
	assert.Equal(t, lcommon.PoolRelayTypeSingleHostName, singlePort.Type)
	require.NotNil(t, singlePort.Port)
	assert.Equal(t, uint32(3001), *singlePort.Port)
	multi := byHost["multi.example"]
	assert.Equal(t, lcommon.PoolRelayTypeMultiHostName, multi.Type)
	assert.Nil(t, multi.Port)
	addr := byHost[""]
	assert.Equal(t, lcommon.PoolRelayTypeSingleHostAddress, addr.Type)
	require.NotNil(t, addr.Ipv4)
	assert.True(t, addr.Ipv4.Equal(ipv4))
}
