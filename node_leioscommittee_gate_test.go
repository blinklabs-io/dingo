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
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"testing"

	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/leios"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLedgerStateConfigLeiosCommitteeOnlyForMusashi pins the gate on the
// GetLeiosCommittee local state query. A node that is not the Leios prototype
// must keep answering it as unsupported whatever its era or run mode.
func TestLedgerStateConfigLeiosCommitteeOnlyForMusashi(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		network      string
		networkMagic uint32
		runMode      internalconfig.RunMode
		startEra     internalconfig.StartEra
		want         bool
	}{
		{name: "musashi by name", network: "musashi", want: true},
		{name: "musashi by magic", networkMagic: 164, want: true},
		{name: "mainnet", network: "mainnet", networkMagic: 764824073},
		{name: "preprod", network: "preprod", networkMagic: 1},
		{name: "preview", network: "preview", networkMagic: 2},
		{name: "devnet", network: "devnet", networkMagic: 42},
		{
			name:         "preview in the Dijkstra era",
			network:      "preview",
			networkMagic: 2,
			startEra:     internalconfig.StartEraDijkstra,
		},
		{
			name:         "preprod in leios run mode",
			network:      "preprod",
			networkMagic: 1,
			runMode:      internalconfig.RunModeLeios,
		},
		{
			name:         "musashi name with mainnet magic",
			network:      "musashi",
			networkMagic: 764824073,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			n := &Node{config: Config{cfg: &internalconfig.Config{
				Network:      tt.network,
				NetworkMagic: tt.networkMagic,
				RunMode:      tt.runMode,
				StartEra:     tt.startEra,
			}}}
			assert.Equal(
				t,
				tt.want,
				n.ledgerStateConfig().LeiosCommittee != nil,
			)
		})
	}
	assert.Nil(
		t,
		(&Node{config: Config{}}).ledgerStateConfig().LeiosCommittee,
		"a zero config leaves the query unsupported",
	)
}

// TestLeiosCommitteeQueryWithoutVoteManager fails the query, rather than
// answering with an empty committee, while no vote manager is running.
func TestLeiosCommitteeQueryWithoutVoteManager(t *testing.T) {
	t.Parallel()

	n := &Node{config: Config{cfg: &internalconfig.Config{
		Network: "musashi",
	}}}
	query := n.leiosCommitteeQuery()
	require.NotNil(t, query)

	seats, err := query(5)
	require.ErrorContains(t, err, "leios vote manager is unavailable")
	require.Nil(t, seats)
}

// Only an empty stake snapshot is reported as a committee that is not yet
// available; any other failure reaches the query unchanged.
func TestLeiosCommitteeQueryError(t *testing.T) {
	t.Parallel()
	for _, notYet := range []error{
		leios.ErrEmptyStakeDistribution,
		fmt.Errorf("compute committee for epoch 3: %w", leios.ErrEmptyStakeDistribution),
		leios.ErrZeroTotalActiveStake,
	} {
		assert.ErrorIs(
			t,
			leiosCommitteeQueryError(notYet),
			ledger.ErrLeiosCommitteeNotYetAvailable,
		)
	}
	for _, operational := range []error{
		leios.ErrVoteManagerStopped,
		leios.ErrCommitteeComputationBacklog,
		errors.New("get pool stake snapshots: database is closed"),
	} {
		got := leiosCommitteeQueryError(operational)
		assert.ErrorIs(t, got, operational)
		assert.NotErrorIs(t, got, ledger.ErrLeiosCommitteeNotYetAvailable)
	}
}

// TestLeiosCommitteeReplySeats carries each seat's pool id into the reply, and
// leaves the key of a seat without one nil, never an empty byte string.
func TestLeiosCommitteeReplySeats(t *testing.T) {
	t.Parallel()
	poolA := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0a}, 28))
	poolB := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x0b}, 28))
	key := bytes.Repeat([]byte{0xaa}, 48)

	got := leiosCommitteeReplySeats([]leios.CommitteeSeat{
		{Weight: big.NewRat(1, 4), PublicKey: key, PoolKeyHash: poolA},
		{Weight: big.NewRat(3, 4), PublicKey: []byte{}, PoolKeyHash: poolB},
	})

	require.Len(t, got, 2)
	assert.Equal(t, poolA, got[0].PoolId)
	assert.Equal(t, key, got[0].VKey)
	assert.Equal(t, poolB, got[1].PoolId)
	assert.Nil(t, got[1].VKey)
	assert.NotNil(t, leiosCommitteeReplySeats(nil))
}
