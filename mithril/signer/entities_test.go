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

package signer

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/mithril"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Roots computed by the mithril 2650.0 signable builders: the Cardano database
// root of chunks 0-2 of database/immutable/testdata, the Cardano stake
// distribution root of upstreamStakes, and the Cardano transactions root of
// testdata up to block 29429.
const (
	upstreamDatabaseRoot     = "fae3bde40502b2d14df859d63bdac4ef33057b6e7db11fd01eb3e222c6c4a1ed"
	upstreamStakeRoot        = "eb027a2656748902b8617c642fb23c476825c87637a0ca579755b3eae476ba0e"
	upstreamTransactionsRoot = "471527e33832a987c98c75b5a4035dfebb8dc91997c4b48e2a9ad76d27019f0a"
)

func upstreamStakes() map[lcommon.PoolKeyHash]uint64 {
	stakes := map[lcommon.PoolKeyHash]uint64{}
	for b, stake := range map[byte]uint64{
		0x00: 1, 0x08: 20, 0x50: 300, 0x7b: 4000,
		0xa5: 50000, 0xf8: 600000, 0xff: 7,
	} {
		var pool lcommon.PoolKeyHash
		for i := range pool {
			pool[i] = b
		}
		stakes[pool] = stake
	}
	return stakes
}

// immutableFixture copies chunks 0-3 of the testdata ImmutableDB, so chunk 2
// is the last completed one.
func immutableFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for num := range 4 {
		for _, ext := range []string{"chunk", "primary", "secondary"} {
			name := fmt.Sprintf("%05d.%s", num, ext)
			src, err := os.Open(filepath.Join(
				"..", "..", "database", "immutable", "testdata", name,
			))
			require.NoError(t, err)
			dst, err := os.Create(filepath.Join(dir, name))
			require.NoError(t, err)
			_, err = io.Copy(dst, src)
			require.NoError(t, err)
			require.NoError(t, src.Close())
			require.NoError(t, dst.Close())
		}
	}
	return dir
}

// wantEntitySignature is the signature submission for an entity whose message
// adds parts to the parts every message of the epoch carries.
func (s *testSigner) wantEntitySignature(
	t *testing.T,
	entity map[string]any,
	parts map[string]string,
) map[string]any {
	t.Helper()
	registration := func(signers []mithril.AggregatorSigner) *mithril.STMClosedRegistration {
		var parties []mithril.MithrilStakeDistributionParty
		for _, signer := range signers {
			parties = append(parties, mithril.MithrilStakeDistributionParty{
				PartyID:         signer.PartyID,
				Stake:           s.stub.stakes[signer.PartyID],
				VerificationKey: signer.VerificationKey,
			})
		}
		reg, err := mithril.NewSTMClosedRegistration(parties)
		require.NoError(t, err)
		return reg
	}
	nextAVK, err := registration(s.stub.next).AggregateVerificationKey()
	require.NoError(t, err)
	parts["next_aggregate_verification_key"] = nextAVK
	parts["next_protocol_parameters"] = testNextParams.ComputeHash()
	parts["current_epoch"] = strconv.Itoa(testEpoch)
	message := mithril.ProtocolMessage{MessageParts: parts}.ComputeHash()
	signature, err := s.stmKey.Sign(
		[]byte(message), registration(s.stub.current), testParams,
	)
	require.NoError(t, err)
	return map[string]any{
		"entity_type":    entity,
		"party_id":       s.PartyID(),
		"signature":      signature.Encode(),
		"indexes":        []any{0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0},
		"signed_message": message,
	}
}

func TestRoundSignsEveryEntityTypeTheAggregatorEnables(t *testing.T) {
	t.Parallel()
	immutableDir := immutableFixture(t)
	beacons := make(chan uint64, 4)
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		configure: func(cfg *Config) {
			cfg.ImmutableDir = func() (string, bool) { return immutableDir, true }
			cfg.StakeDistribution = func(
				epoch uint64,
			) (map[lcommon.PoolKeyHash]uint64, error) {
				// Upstream signs the distribution of epoch e with the
				// snapshot of epoch e+2.
				if epoch != testEpoch+1 {
					return nil, fmt.Errorf(
						"no distribution for epoch %d",
						epoch,
					)
				}
				return upstreamStakes(), nil
			}
			cfg.ChainTip = func() (uint64, uint64, error) {
				return testEpoch, 29551, nil
			}
			cfg.TransactionsRoot = func(
				_ context.Context,
				block uint64,
			) (string, error) {
				beacons <- block
				return upstreamTransactionsRoot, nil
			}
		},
	})
	s.stub.entityTypes = []string{
		"MithrilStakeDistribution", "CardanoStakeDistribution",
		"CardanoDatabase", "CardanoTransactions",
	}

	require.NoError(t, s.round(t.Context()))

	want := []map[string]any{
		s.wantEntitySignature(t,
			map[string]any{"MithrilStakeDistribution": float64(testEpoch)},
			map[string]string{},
		),
		s.wantEntitySignature(t,
			map[string]any{"CardanoStakeDistribution": float64(testEpoch - 1)},
			map[string]string{
				"cardano_stake_distribution_epoch": strconv.Itoa(
					testEpoch - 1,
				),
				"cardano_stake_distribution_merkle_root": upstreamStakeRoot,
			},
		),
		s.wantEntitySignature(t,
			map[string]any{"CardanoDatabase": map[string]any{
				"epoch":                 float64(testEpoch),
				"immutable_file_number": 2.0,
			}},
			map[string]string{
				"cardano_database_merkle_root": upstreamDatabaseRoot,
			},
		),
		// floor((29551-100)/30)*30-1
		s.wantEntitySignature(
			t,
			map[string]any{
				"CardanoTransactions": []any{float64(testEpoch), 29429.0},
			},
			map[string]string{
				"cardano_transactions_merkle_root": upstreamTransactionsRoot,
				"latest_block_number":              "29429",
			},
		),
	}
	for _, signature := range want {
		assert.Equal(t, signature, testutil.RequireReceive(
			t, s.stub.signatures, testWait, "signature",
		))
	}
	assert.Equal(t, uint64(29429), testutil.RequireReceive(
		t, beacons, testWait, "transactions beacon",
	))

	// Nothing is signed twice for one beacon.
	require.NoError(t, s.round(t.Context()))
	assert.Empty(t, s.stub.signatures)
}

// Data the node cannot provide yet leaves the other signatures in place, and
// its round is signed once the data is there.
func TestRoundRetriesEntitiesItCannotSignYet(t *testing.T) {
	t.Parallel()
	var tipEpoch atomic.Uint64
	var unavailable atomic.Bool
	tipEpoch.Store(testEpoch - 1)
	unavailable.Store(true)
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		configure: func(cfg *Config) {
			// No ImmutableDB, as with history expiry.
			cfg.ImmutableDir = func() (string, bool) { return "", false }
			cfg.ChainTip = func() (uint64, uint64, error) {
				return tipEpoch.Load(), 29551, nil
			}
			cfg.TransactionsRoot = func(
				context.Context, uint64,
			) (string, error) {
				if unavailable.Load() {
					return "", mithril.ErrBackfillInProgress
				}
				return upstreamTransactionsRoot, nil
			}
		},
	})
	s.stub.entityTypes = []string{"CardanoDatabase", "CardanoTransactions"}
	next := func() map[string]any {
		t.Helper()
		got := testutil.RequireReceive(
			t, s.stub.signatures, testWait, "signature",
		)
		entity, ok := got["entity_type"].(map[string]any)
		require.True(t, ok)
		return entity
	}

	// A node behind the aggregator's epoch signs only the Mithril stake
	// distribution.
	require.NoError(t, s.round(t.Context()))
	assert.Contains(t, next(), "MithrilStakeDistribution")
	assert.Empty(t, s.stub.signatures)

	// The database is skipped, and the transactions are still being indexed.
	tipEpoch.Store(testEpoch)
	require.NoError(t, s.round(t.Context()))
	assert.Empty(t, s.stub.signatures)

	unavailable.Store(false)
	require.NoError(t, s.round(t.Context()))
	assert.Contains(t, next(), "CardanoTransactions")
	assert.Empty(t, s.stub.signatures)
}
