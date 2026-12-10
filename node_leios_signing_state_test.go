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
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/leios"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestRestoreRetainsLocalLeiosSigningState(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	current := filepath.Join(parent, "data")
	staging := filepath.Join(parent, "staging")
	require.NoError(t, os.MkdirAll(current, 0o700))
	require.NoError(t, os.MkdirAll(staging, 0o700))
	key, err := leios.ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	network := []byte("genesis")
	rb := lcommon.NewBlake2b256([]byte("first"))
	makeStore := func(dir string) *leios.FileLocalVoteSafety {
		store, err := leios.NewFileLocalVoteSafety(
			filepath.Join(dir, leiosSigningStateDir),
			network,
		)
		require.NoError(t, err)
		return store
	}
	require.NoError(
		t,
		makeStore(current).Reserve(key.PublicKeyBytes(), 600, rb),
	)
	require.NoError(
		t,
		makeStore(staging).Reserve(key.PublicKeyBytes(), 100, rb),
	)
	n := newSwapTestNode(t, current)
	backup, err := n.swapInRestoredDataDir(staging)
	require.NoError(t, err)
	for _, dir := range []string{current, backup} {
		store := makeStore(dir)
		require.ErrorIs(
			t,
			store.Reserve(key.PublicKeyBytes(), 599, rb),
			leios.ErrLocalVoteConflict,
		)
		require.NoError(t, store.Reserve(key.PublicKeyBytes(), 600, rb))
	}
}

func TestRestoreDoesNotImportAnotherNodesSigningState(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	current := filepath.Join(parent, "data")
	staging := filepath.Join(parent, "staging")
	require.NoError(t, os.MkdirAll(current, 0o700))
	require.NoError(
		t,
		os.MkdirAll(filepath.Join(staging, leiosSigningStateDir), 0o700),
	)
	foreign := filepath.Join(staging, leiosSigningStateDir, "foreign.state")
	require.NoError(t, os.WriteFile(foreign, []byte("snapshot history"), 0o600))
	_, err := newSwapTestNode(t, current).swapInRestoredDataDir(staging)
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(current, leiosSigningStateDir))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestRestoreAbortsBeforeSwapOnSigningStateError(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	current := filepath.Join(parent, "data")
	staging := filepath.Join(parent, "staging")
	require.NoError(t, os.MkdirAll(current, 0o700))
	require.NoError(t, os.MkdirAll(staging, 0o700))
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(current, leiosSigningStateDir),
			[]byte("not a directory"),
			0o600,
		),
	)
	_, err := newSwapTestNode(t, current).swapInRestoredDataDir(staging)
	require.ErrorContains(t, err, "preserve leios signing state")
	require.DirExists(t, current)
	require.DirExists(t, staging)
	require.NoDirExists(t, current+preRestoreBackupSuffix)
}

func TestNodeLeiosSigningIdentity(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key, err := leios.ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	rb := lcommon.NewBlake2b256([]byte("rb"))
	build := func(genesis string, magic uint32) leios.LocalVoteSafetyStore {
		cfg := NewConfig(
			WithDatabasePath(dir),
			WithNetworkMagic(magic),
			WithCardanoNodeConfig(
				&cardano.CardanoNodeConfig{ShelleyGenesisHash: genesis},
			),
		)
		cfg.dataDir = dir
		n := &Node{config: cfg}
		store, err := n.newLeiosSigningState(t.Context())
		require.NoError(t, err)
		return store
	}
	require.NoError(t, build("aabb", 1).Reserve(key.PublicKeyBytes(), 600, rb))
	require.ErrorIs(
		t,
		build("AABB", 1).Reserve(key.PublicKeyBytes(), 599, rb),
		leios.ErrLocalVoteConflict,
	)
	require.NoError(t, build("aabb", 2).Reserve(key.PublicKeyBytes(), 1, rb))
	require.NoError(t, build("ccdd", 1).Reserve(key.PublicKeyBytes(), 1, rb))
	require.Error(t, build("", 1).Reserve(key.PublicKeyBytes(), 1, rb))
	n := &Node{config: NewConfig()}
	missing, err := n.newLeiosSigningState(t.Context())
	require.NoError(t, err)
	require.Error(t, missing.Reserve(key.PublicKeyBytes(), 1, rb))
}

type blockedLeiosSigningReservation struct {
	inner   leios.LocalVoteSafetyStore
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockedLeiosSigningReservation) Reserve(
	key []byte, slot uint64, rb lcommon.Blake2b256,
) error {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return s.inner.Reserve(key, slot, rb)
}

func TestLiveRestoreAbortsWithPendingLeiosSigningReservation(t *testing.T) {
	t.Parallel()
	n, _ := newLiveLifecycleTestNode(t, 1)
	snapshotDir := snapshotTestDir(t, "signing-reservation-snapshot")
	_, err := lifecycleSnapshot(t, n, snapshotDir)
	require.NoError(t, err)
	originalDB := n.db
	marker := filepath.Join(n.config.dataDir, "signing-reservation-marker")
	require.NoError(t, os.WriteFile(marker, []byte("live data"), 0o600))
	inner, err := leios.NewFileLocalVoteSafety(
		filepath.Join(n.config.dataDir, leiosSigningStateDir),
		[]byte("genesis"),
	)
	require.NoError(t, err)
	gate := &blockedLeiosSigningReservation{
		inner:   inner,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	key, err := leios.ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	proof, err := leios.SignLeiosKeyProofOfPossession(key)
	require.NoError(t, err)
	var pool lcommon.PoolKeyHash
	pool[0] = 1
	provider := &startupLeiosReplayProvider{
		recovered: true,
		poolHash:  hex.EncodeToString(pool[:]),
		key: &lcommon.LeiosKey{
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: proof,
		},
		slotOnset: time.Now().Add(-time.Second),
	}
	mgr, err := leios.NewVoteManager(leios.VoteManagerConfig{
		EventBus: n.eventBus, StakeProvider: provider, EpochProvider: startupLeiosEpochProvider{},
		ParamsProvider: provider, KeyProvider: provider, SlotProvider: provider, VotingParamsProvider: provider,
		LocalVoteSafety: gate,
	})
	require.NoError(t, err)
	require.NoError(t, mgr.Start(t.Context()))
	n.leiosVoteManager = mgr
	require.NoError(t, mgr.EnableVoting(pool, key))
	rb := lcommon.NewBlake2b256([]byte("rb"))
	eb := lcommon.NewBlake2b256([]byte("eb"))
	mgr.ObserveAnnouncementArrival(501, rb, eb, provider.slotOnset)
	mgr.ObserveAnnouncement(501, rb, eb)
	emissionDone := make(chan struct{})
	go func() { mgr.HandleValidatedEndorserBlock(501, rb, eb); close(emissionDone) }()
	testutil.RequireReceive(
		t,
		gate.entered,
		testutil.AsyncWait,
		"local reservation starts",
	)
	n.config.cfg.ShutdownTimeout = "100ms"
	_, err = n.Restore(context.Background(), snapshotDir)
	require.ErrorIs(t, err, errStorageDrainUnconfirmed)
	require.ErrorContains(t, err, "leios vote manager")
	require.Same(
		t,
		originalDB,
		n.db,
		"unconfirmed writer must retain live storage",
	)
	require.FileExists(
		t,
		marker,
		"restore must not swap the active data directory",
	)
	require.NoDirExists(t, n.config.dataDir+preRestoreBackupSuffix)
	release()
	testutil.RequireReceive(
		t,
		emissionDone,
		testutil.AsyncWait,
		"reservation exits after restore aborts",
	)
	require.NoError(t, mgr.Stop())
}

func TestInterruptedRestoreRetainsLocalSigningFloor(t *testing.T) {
	t.Parallel()
	for _, betweenRenames := range []bool{false, true} {
		name := "both_directories_present"
		if betweenRenames {
			name = "between_renames"
		}
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			current := filepath.Join(parent, "data")
			staging := filepath.Join(parent, "staging")
			require.NoError(t, os.Mkdir(current, 0o700))
			require.NoError(t, os.Mkdir(staging, 0o700))
			key, err := leios.ParseVoteSigningKey(
				"0000000000000000000000000000000000000000000000000000000000000001",
			)
			require.NoError(t, err)
			rb := lcommon.NewBlake2b256([]byte("rb"))
			makeStore := func() *leios.FileLocalVoteSafety {
				store, err := leios.NewFileLocalVoteSafety(
					filepath.Join(current, leiosSigningStateDir),
					[]byte("genesis"),
				)
				require.NoError(t, err)
				return store
			}
			require.NoError(
				t,
				makeStore().Reserve(key.PublicKeyBytes(), 600, rb),
			)
			n := newSwapTestNode(t, current)
			_, err = n.swapInRestoredDataDir(staging)
			require.NoError(t, err)
			floor := uint64(601)
			if betweenRenames {
				require.NoError(t, os.RemoveAll(current))
				floor = 600
			} else {
				require.NoError(t, makeStore().Reserve(key.PublicKeyBytes(), floor, rb))
			}
			require.NoError(t, n.reconcileInterruptedLiveRestoreSwap())
			require.ErrorIs(
				t,
				makeStore().Reserve(key.PublicKeyBytes(), floor-1, rb),
				leios.ErrLocalVoteConflict,
			)
			require.NoError(
				t,
				makeStore().Reserve(key.PublicKeyBytes(), floor, rb),
			)
		})
	}
}
