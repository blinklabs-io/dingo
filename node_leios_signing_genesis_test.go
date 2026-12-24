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

package dingo

import (
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/leios"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// A restart that omits a genesis file the database already recorded must
// keep the signing identity, or the previous floor becomes unreachable.
func TestLeiosSigningIdentityUsesPersistedGenesisHashes(t *testing.T) {
	t.Parallel()
	n, _ := newLiveLifecycleTestNode(t, 1)
	key, err := leios.ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	full := &cardano.CardanoNodeConfig{
		ByronGenesisHash:    "11",
		ShelleyGenesisHash:  "22",
		AlonzoGenesisHash:   "33",
		ConwayGenesisHash:   "44",
		DijkstraGenesisHash: "55",
	}
	n.config.cardanoNodeConfig = full
	require.NoError(
		t,
		n.db.EnforceNodeSettings(t.Context(), n.nodeSettingsGateValues()),
	)
	store, err := n.newLeiosSigningState(t.Context())
	require.NoError(t, err)
	signed := lcommon.NewBlake2b256([]byte("signed"))
	require.NoError(t, store.Reserve(key.PublicKeyBytes(), 600, signed))

	n.config.cardanoNodeConfig = &cardano.CardanoNodeConfig{
		ShelleyGenesisHash: full.ShelleyGenesisHash,
	}
	restarted, err := n.newLeiosSigningState(t.Context())
	require.NoError(t, err)
	require.ErrorIs(
		t,
		restarted.Reserve(
			key.PublicKeyBytes(),
			600,
			lcommon.NewBlake2b256([]byte("rival")),
		),
		leios.ErrLocalVoteConflict,
	)
}
