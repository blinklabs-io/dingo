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

package blockfrost

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// malformedHashStore returns rows carrying a malformed hash from the reads
// behind each blockfrost path under test; a nil field keeps the real read.
type malformedHashStore struct {
	metadata.MetadataStore
	retiring       []models.PoolRetiringRow
	activePools    [][]byte
	stakeProbe     bool
	stakePoolCount int
	delegations    []models.AccountDelegationHistoryRow
	delegationSize int
}

func (s *malformedHashStore) GetRetiringPools(
	currentEpoch uint64,
	txn types.Txn,
) ([]models.PoolRetiringRow, error) {
	if s.retiring == nil {
		return s.MetadataStore.GetRetiringPools(currentEpoch, txn)
	}
	return s.retiring, nil
}

func (s *malformedHashStore) GetRetiringPoolsPage(
	currentEpoch uint64,
	limit, offset int,
	descending bool,
	txn types.Txn,
) ([]models.PoolRetiringRow, int, error) {
	if s.retiring == nil {
		return s.MetadataStore.GetRetiringPoolsPage(
			currentEpoch, limit, offset, descending, txn,
		)
	}
	rows := slices.Clone(s.retiring)
	if descending {
		slices.Reverse(rows)
	}
	total := len(rows)
	if offset >= total {
		return []models.PoolRetiringRow{}, total, nil
	}
	return rows[offset:min(offset+limit, total)], total, nil
}

func (s *malformedHashStore) GetActivePoolKeyHashes(
	txn types.Txn,
) ([][]byte, error) {
	if s.activePools == nil {
		return s.MetadataStore.GetActivePoolKeyHashes(txn)
	}
	return s.activePools, nil
}

func (s *malformedHashStore) GetActivePoolKeyHashesOrdered(
	txn types.Txn,
) ([][]byte, error) {
	if s.activePools == nil {
		return s.MetadataStore.GetActivePoolKeyHashesOrdered(txn)
	}
	return s.activePools, nil
}

func TestPoolsExtendedPaginatesBeforeEnrichment(t *testing.T) {
	t.Parallel()
	pool := bytes.Repeat([]byte{0x61}, lcommon.Blake2b224Size)
	allPools := make([][]byte, 100)
	for i := range allPools {
		allPools[i] = pool
	}

	t.Run("small page", func(t *testing.T) {
		t.Parallel()
		store := &malformedHashStore{
			activePools: allPools,
			stakeProbe:  true,
		}
		adapter := newMalformedHashAdapter(t, store, nil)
		_, _, err := adapter.PoolsExtended(
			context.Background(),
			PaginationParams{Count: 1, Page: 2, Order: PaginationOrderDesc},
		)
		require.ErrorContains(t, err, "stop after stake probe")
		require.Equal(t, 1, store.stakePoolCount)
	})

	t.Run("out of range", func(t *testing.T) {
		t.Parallel()
		store := &malformedHashStore{
			activePools: allPools,
			stakeProbe:  true,
		}
		adapter := newMalformedHashAdapter(t, store, nil)
		pools, total, err := adapter.PoolsExtended(
			context.Background(),
			PaginationParams{Count: 10, Page: 11, Order: PaginationOrderAsc},
		)
		require.NoError(t, err)
		require.Empty(t, pools)
		require.Equal(t, 100, total)
		require.Zero(t, store.stakePoolCount)
	})

	t.Run("cancelled request", func(t *testing.T) {
		t.Parallel()
		store := &malformedHashStore{}
		adapter := newMalformedHashAdapter(t, store, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := adapter.PoolsExtended(
			ctx,
			PaginationParams{Count: 1, Page: 1, Order: PaginationOrderAsc},
		)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func (s *malformedHashStore) GetPoolLiveStakes(
	poolKeyHashes [][]byte,
	txn types.Txn,
) (map[string]uint64, map[string]uint64, error) {
	if !s.stakeProbe {
		return s.MetadataStore.GetPoolLiveStakes(poolKeyHashes, txn)
	}
	s.stakePoolCount = len(poolKeyHashes)
	return nil, nil, errors.New("stop after stake probe")
}

func (s *malformedHashStore) CountAccountDelegationHistoryByCredential(
	tag uint8,
	key []byte,
	txn types.Txn,
) (int, error) {
	if s.delegations == nil {
		return s.MetadataStore.CountAccountDelegationHistoryByCredential(
			tag, key, txn,
		)
	}
	return len(s.delegations), nil
}

func (s *malformedHashStore) GetAccountDelegationHistoryByCredential(
	tag uint8,
	key []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.AccountDelegationHistoryRow, error) {
	if s.delegations == nil {
		return s.MetadataStore.GetAccountDelegationHistoryByCredential(
			tag, key, limit, offset, order, txn,
		)
	}
	return s.delegations, nil
}

// RebuildAddressTransactionIndex forwards the capability an API-mode database
// requires of its metadata store, which embedding the interface hides.
func (s *malformedHashStore) RebuildAddressTransactionIndex(
	ctx context.Context,
	rebuild func(context.Context, models.Transaction) ([]models.AddressTransaction, error),
) error {
	return s.MetadataStore.(metadata.AddressTransactionIndexRebuilder).
		RebuildAddressTransactionIndex(ctx, rebuild)
}

func newMalformedHashAdapter(
	t *testing.T,
	store *malformedHashStore,
	seed func(db *database.Database),
) *NodeAdapter {
	t.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	adapter, raw, db := newDBBackedAdapterWithIndexer(
		t,
		dbtest.IndexerOptions{
			WrapMetadata: func(
				inner metadata.MetadataStore,
			) metadata.MetadataStore {
				store.MetadataStore = inner
				return store
			},
		},
		nodeConfig,
	)
	seedEpochs(t, adapter, raw, 0, 1)
	if seed != nil {
		seed(db)
	}
	return adapter
}

// TestBlockfrostRejectsMalformedStoredHashes drives each blockfrost path
// that renders a stored hash through a row whose hash is one byte short.
// Padded, the value would render as the id of an unrelated pool or account.
func TestBlockfrostRejectsMalformedStoredHashes(t *testing.T) {
	t.Parallel()
	short := bytes.Repeat([]byte{0x51}, lcommon.Blake2b224Size-1)
	stakingKey := bytes.Repeat([]byte{0x52}, lcommon.Blake2b224Size)
	poolKey := bytes.Repeat([]byte{0x53}, lcommon.Blake2b224Size)
	vrfKey := bytes.Repeat([]byte{0x54}, lcommon.Blake2b256Size)
	page := PaginationParams{Count: 10, Page: 1}
	importPool := func(rewardAccount, owner []byte) func(*database.Database) {
		return func(db *database.Database) {
			require.NoError(t, db.Metadata().ImportPool(
				&models.Pool{
					PoolKeyHash:   poolKey,
					VrfKeyHash:    vrfKey,
					RewardAccount: rewardAccount,
				},
				&models.PoolRegistration{
					PoolKeyHash:   poolKey,
					VrfKeyHash:    vrfKey,
					RewardAccount: rewardAccount,
					Owners: []models.PoolRegistrationOwner{{
						KeyHash: owner,
					}},
				},
				nil,
			))
		}
	}
	createAccount := func(pool []byte) func(*database.Database) {
		return func(db *database.Database) {
			require.NoError(t, db.CreateAccount(context.Background(), nil, &models.Account{
				StakingKey: stakingKey,
				Pool:       pool,
				Active:     true,
			}))
		}
	}
	stakeAddress := func(t *testing.T) string {
		return newRewardHistoryStakeAddress(t, stakingKey)
	}

	for _, tc := range []struct {
		name  string
		store *malformedHashStore
		seed  func(*database.Database)
		call  func(*testing.T, *NodeAdapter) error
		want  string
	}{
		{
			name: "PoolsRetiring",
			store: &malformedHashStore{retiring: []models.PoolRetiringRow{{
				PoolKeyHash: short,
				Epoch:       5,
			}}},
			call: func(_ *testing.T, a *NodeAdapter) error {
				_, _, err := a.PoolsRetiring(context.Background(), page)
				return err
			},
			want: "retiring pool key hash",
		},
		{
			name:  "PoolsExtended",
			store: &malformedHashStore{activePools: [][]byte{short}},
			call: func(_ *testing.T, a *NodeAdapter) error {
				_, _, err := a.PoolsExtended(context.Background(), page)
				return err
			},
			want: "active pool key hash",
		},
		{
			name:  "Account",
			store: &malformedHashStore{},
			seed:  createAccount(short),
			call: func(t *testing.T, a *NodeAdapter) error {
				_, err := a.Account(context.Background(), stakeAddress(t))
				return err
			},
			want: "delegated pool key hash",
		},
		{
			name: "AccountDelegationHistory",
			store: &malformedHashStore{
				delegations: []models.AccountDelegationHistoryRow{{
					PoolKeyHash: short,
					TxHash:      bytes.Repeat([]byte{0x55}, 32),
				}},
			},
			seed: createAccount(nil),
			call: func(t *testing.T, a *NodeAdapter) error {
				_, _, err := a.AccountDelegationHistory(context.Background(), stakeAddress(t), page)
				return err
			},
			want: "delegation pool key hash",
		},
		{
			name:  "AccountRewardHistory",
			store: &malformedHashStore{},
			seed: func(db *database.Database) {
				createAccount(nil)(db)
				require.NoError(t, db.Metadata().SaveRewardAccountOutputs(
					[]*models.RewardAccountOutput{{
						Epoch:         10,
						CredentialTag: 0,
						StakingKey:    stakingKey,
						PoolKeyHash:   short,
						RewardType:    "member",
						Amount:        1,
						Spendable:     true,
					}},
					nil,
				))
			},
			call: func(t *testing.T, a *NodeAdapter) error {
				_, _, err := a.AccountRewardHistory(context.Background(), stakeAddress(t), page)
				return err
			},
			want: "reward pool key hash",
		},
		{
			name:  "PoolDetail reward account",
			store: &malformedHashStore{},
			seed:  importPool(short, stakingKey),
			call: func(_ *testing.T, a *NodeAdapter) error {
				_, err := a.PoolDetail(context.Background(), hex.EncodeToString(poolKey))
				return err
			},
			want: "pool reward account",
		},
		{
			name:  "PoolDetail owner",
			store: &malformedHashStore{},
			seed:  importPool(stakingKey, short),
			call: func(_ *testing.T, a *NodeAdapter) error {
				_, err := a.PoolDetail(context.Background(), hex.EncodeToString(poolKey))
				return err
			},
			want: "pool owner key hash",
		},
		{
			name:  "Asset",
			store: &malformedHashStore{},
			call: func(_ *testing.T, a *NodeAdapter) error {
				_, err := a.Asset(context.Background(), hex.EncodeToString(short), nil)
				return err
			},
			want: "asset policy ID",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter := newMalformedHashAdapter(t, tc.store, tc.seed)
			err := tc.call(t, adapter)
			require.ErrorContains(t, err, tc.want)
			require.ErrorContains(t, err, "invalid blake2b-224 hash")
		})
	}
}

// A node with no epoch yet lists no pools rather than failing the request.
func TestNodeAdapterPoolsExtendedEmptyBeforeFirstEpoch(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	pools, total, err := adapter.PoolsExtended(
		context.Background(), PaginationParams{Count: 10, Page: 1},
	)
	require.NoError(t, err)
	require.Empty(t, pools)
	require.Zero(t, total)
}

// The CIP-0008 hashed flag is a boolean (or 0/1) in the unprotected header;
// anything else makes the witness malformed rather than unhashed.
func TestCose1HashedFlag(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		header        any
		hashed, valid bool
	}{
		"absent":          {map[string]any{}, false, true},
		"true":            {map[string]any{"hashed": true}, true, true},
		"false":           {map[string]any{"hashed": false}, false, true},
		"one":             {map[string]any{"hashed": uint64(1)}, true, true},
		"two":             {map[string]any{"hashed": uint64(2)}, false, false},
		"text":            {map[string]any{"hashed": "yes"}, false, false},
		"not a map, text": {"hashed", false, false},
	} {
		raw, err := cbor.Encode(tc.header)
		require.NoError(t, err, name)
		hashed, valid := cose1Hashed(raw)
		require.Equal(t, tc.valid, valid, name)
		if valid {
			require.Equal(t, tc.hashed, hashed, name)
		}
	}
}
