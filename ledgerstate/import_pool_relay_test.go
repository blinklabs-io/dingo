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
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// TestPoolImportModelsKeepsRelayType covers a snapshot relay whose fields do
// not name its constructor: a SingleHostName without a port looks like a
// MultiHostName unless the parsed type is stored with it.
func TestPoolImportModelsKeepsRelayType(t *testing.T) {
	t.Parallel()
	pool := ParsedPool{
		PoolKeyHash: make([]byte, lcommon.Blake2b224Size),
		VrfKeyHash:  make([]byte, lcommon.Blake2b256Size),
		Relays: []ParsedRelay{
			{Type: lcommon.PoolRelayTypeSingleHostName, Hostname: "single.example"},
			{Type: lcommon.PoolRelayTypeMultiHostName, Hostname: "multi.example"},
			{Type: lcommon.PoolRelayTypeSingleHostAddress, Port: 3001, IPv4: []byte{10, 0, 0, 1}},
		},
	}
	_, reg := poolImportModels(pool, 1)
	require.Len(t, reg.Relays, 3)
	for i, want := range []int{
		lcommon.PoolRelayTypeSingleHostName,
		lcommon.PoolRelayTypeMultiHostName,
		lcommon.PoolRelayTypeSingleHostAddress,
	} {
		require.NotNil(t, reg.Relays[i].Type, "relay %d type", i)
		require.Equal(t, want, *reg.Relays[i].Type, "relay %d type", i)
	}
}
