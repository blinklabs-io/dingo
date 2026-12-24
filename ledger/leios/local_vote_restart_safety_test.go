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

package leios

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/fsyncdir"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestLocalVoteSafetyReconstructsManagers(t *testing.T) {
	t.Parallel()
	for _, crashBeforeSignature := range []bool{false, true} {
		name := "published"
		if crashBeforeSignature {
			name = "reserved_before_crash"
		}
		t.Run(
			name,
			func(t *testing.T) {
				dir := t.TempDir()
				network := []byte("canonical-genesis-identity")
				rb := lcommon.NewBlake2b256([]byte("first"))
				eb := lcommon.NewBlake2b256([]byte("eb"))
				build := func() *managerFixture {
					store, err := NewFileLocalVoteSafety(dir, network)
					require.NoError(t, err)
					return newHeaderArmingFixture(
						t,
						&fakeSlotProvider{slot: 600},
						func(_ *managerFixture, cfg *VoteManagerConfig) {
							cfg.LocalVoteSafety = store
						},
					)
				}
				old := build()
				enableFixtureVoting(t, old)
				if crashBeforeSignature {
					require.NoError(t, old.mgr.localVoteSafety.Reserve(
						old.keys[headerArmingSeatedVoterId].PublicKeyBytes(),
						600,
						rb,
					))
				} else {
					observeOnTimeAnnouncement(t, old, 600, rb, eb)
					old.mgr.HandleValidatedEndorserBlock(600, rb, eb)
					require.Len(t, old.mgr.VotesByIds([]lcommon.LeiosVoteId{
						{SlotNo: 600, VoterId: headerArmingSeatedVoterId},
					}), 1)
				}

				require.NoError(t, old.mgr.Stop())
				for _, slot := range []uint64{599, 600} {
					replacement := build()
					enableFixtureVoting(t, replacement)

					rival := lcommon.NewBlake2b256([]byte("rival"))
					observeOnTimeAnnouncement(t, replacement, slot, rival, eb)
					replacement.mgr.HandleValidatedEndorserBlock(
						slot,
						rival,
						eb,
					)
					require.Empty(
						t,
						replacement.mgr.VotesByIds(
							[]lcommon.LeiosVoteId{
								{
									SlotNo:  slot,
									VoterId: headerArmingSeatedVoterId,
								},
							},
						),
					)
					require.NoError(t, replacement.mgr.Stop())
				}
				retry := build()
				enableFixtureVoting(t, retry)
				observeOnTimeAnnouncement(t, retry, 600, rb, eb)
				retry.mgr.HandleValidatedEndorserBlock(600, rb, eb)
				require.Len(
					t,
					retry.mgr.VotesByIds(
						[]lcommon.LeiosVoteId{
							{SlotNo: 600, VoterId: headerArmingSeatedVoterId},
						},
					),
					1,
				)
			},
		)
	}
}

func TestLocalVoteSafetyCredentialAndNetworkIdentity(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key, err := ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	other, err := ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000002",
	)
	require.NoError(t, err)
	first, err := NewFileLocalVoteSafety(dir, []byte("genesis-one"))
	require.NoError(t, err)
	rb := lcommon.NewBlake2b256([]byte("first"))
	require.NoError(t, first.Reserve(key.PublicKeyBytes(), 600, rb))
	require.NoError(t, first.Reserve(other.PublicKeyBytes(), 1, rb))
	respin, err := NewFileLocalVoteSafety(dir, []byte("genesis-two"))
	require.NoError(t, err)
	require.NoError(t, respin.Reserve(key.PublicKeyBytes(), 1, rb))
	require.ErrorIs(
		t,
		first.Reserve(key.PublicKeyBytes(), 599, rb),
		ErrLocalVoteConflict,
	)
	require.NoError(t, first.Reserve(key.PublicKeyBytes(), 601, rb))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(
		t,
		entries,
		6,
		"one fixed state and lock per credential and genesis",
	)
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".state" {
			info, err := entry.Info()
			require.NoError(t, err)
			require.EqualValues(t, localVoteStateSize, info.Size())
		}
	}
}

func TestLocalVoteSafetyFailurePreventsSigning(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(path, []byte("occupied"), 0o600))
	store, err := NewFileLocalVoteSafety(path, []byte("genesis"))
	require.NoError(t, err)
	f := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.LocalVoteSafety = store
		},
	)
	enableFixtureVoting(t, f)

	rb := lcommon.NewBlake2b256([]byte("rb"))
	eb := lcommon.NewBlake2b256([]byte("eb"))
	f.mgr.ObserveAnnouncement(600, rb, eb)
	f.mgr.HandleValidatedEndorserBlock(600, rb, eb)
	sig, ok := f.mgr.signLocalVote(
		&localVotePlan{rbHash: rb, record: announcementRecord{slot: 600}},
		localVoteCandidate{key: f.keys[headerArmingSeatedVoterId]},
	)
	require.False(t, ok)
	require.Nil(t, sig)
	require.Empty(
		t,
		f.mgr.VotesByIds(
			[]lcommon.LeiosVoteId{
				{SlotNo: 600, VoterId: headerArmingSeatedVoterId},
			},
		),
	)
}

func TestLocalVoteSafetyIndependentStoresSerialize(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key, err := ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, tag := range []byte{1, 2} {
		store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
		require.NoError(t, err)
		wg.Go(func() {
			<-start
			rb := lcommon.NewBlake2b256([]byte{tag})
			results <- store.Reserve(key.PublicKeyBytes(), 600, rb)
		})
	}
	close(start)
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	require.Equal(t, 1, successes)
}

func TestLocalVoteSafetyCorruptionFailsClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key, err := ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	rb := lcommon.NewBlake2b256([]byte("rb"))
	require.NoError(t, store.Reserve(key.PublicKeyBytes(), 600, rb))
	states, err := filepath.Glob(filepath.Join(dir, "*.state"))
	require.NoError(t, err)
	require.Len(t, states, 1)
	raw, err := os.ReadFile(states[0])
	require.NoError(t, err)
	raw[40] ^= 1
	require.NoError(t, os.WriteFile(states[0], raw, 0o600))
	replacement, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	require.ErrorContains(
		t,
		replacement.Reserve(key.PublicKeyBytes(), 601, rb),
		"corrupt",
	)
}

func TestLocalVoteSafetyDirectorySyncFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	failedSync := errors.New("directory sync failed after rename")
	store.syncDirectory = func(path string) error {
		if path == dir {
			states, err := filepath.Glob(filepath.Join(dir, "*.state"))
			require.NoError(t, err)
			require.Len(t, states, 1)
			_, err = readLocalVoteState(states[0])
			require.NoError(
				t,
				err,
				"replacement contents precede directory durability",
			)
			return failedSync
		}
		return fsyncdir.Sync(path)
	}
	f := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.LocalVoteSafety = store
		},
	)
	plan := &localVotePlan{
		rbHash: lcommon.NewBlake2b256([]byte("rb")),
		record: announcementRecord{slot: 600},
	}
	candidate := localVoteCandidate{key: f.keys[headerArmingSeatedVoterId]}
	signature, ok := f.mgr.signLocalVote(plan, candidate)
	require.False(t, ok)
	require.Nil(
		t,
		signature,
		"unconfirmed durability must not produce a signature",
	)
	replacement, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	require.ErrorIs(
		t,
		replacement.Reserve(
			candidate.key.PublicKeyBytes(),
			600,
			lcommon.NewBlake2b256([]byte("conflict")),
		),
		ErrLocalVoteConflict,
	)
	require.NoError(
		t,
		replacement.Reserve(candidate.key.PublicKeyBytes(), 600, plan.rbHash),
	)
}

func TestLocalVoteSafetyAllowsDistinctLocalSeats(t *testing.T) {
	t.Parallel()
	store, err := NewFileLocalVoteSafety(t.TempDir(), []byte("genesis"))
	require.NoError(t, err)
	f := newHeaderArmingFixture(
		t,
		&fakeSlotProvider{slot: 600},
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.LocalVoteSafety = store
		},
	)
	keys := make([]*VoteSigningKey, 0, len(f.keys))
	for _, key := range f.keys {
		keys = append(keys, key)
	}
	require.NoError(t, f.mgr.ConfigureVotingKeys(keys))
	rb := lcommon.NewBlake2b256([]byte("rb"))
	eb := lcommon.NewBlake2b256([]byte("eb"))
	observeOnTimeAnnouncement(t, f, 600, rb, eb)
	f.mgr.HandleValidatedEndorserBlock(600, rb, eb)
	for id := range f.keys {
		require.Len(
			t,
			f.mgr.VotesByIds([]lcommon.LeiosVoteId{{SlotNo: 600, VoterId: id}}),
			1,
		)
	}
}

func TestLocalVoteSafetyOverlappingBatches(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var keys [][]byte
	for _, value := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10} {
		key, err := ParseVoteSigningKey(fmt.Sprintf("%064x", value))
		require.NoError(t, err)
		keys = append(keys, key.PublicKeyBytes())
	}
	reverse := slices.Clone(keys)
	slices.Reverse(reverse)
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i, selected := range [][][]byte{keys, reverse} {
		store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
		require.NoError(t, err)
		wg.Go(func() {
			<-start
			rb := lcommon.NewBlake2b256([]byte{byte(i + 1)})
			results <- store.ReserveBatch(selected, 600, rb)
		})
	}
	close(start)
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	require.Equal(t, 1, successes)
	replacement, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	for _, key := range keys {
		require.ErrorIs(
			t,
			replacement.Reserve(
				key,
				599,
				lcommon.NewBlake2b256([]byte("older")),
			),
			ErrLocalVoteConflict,
		)
	}
}

func TestLocalVoteSafetyBatchConflictPreventsAllVotes(t *testing.T) {
	t.Parallel()
	store, err := NewFileLocalVoteSafety(t.TempDir(), []byte("genesis"))
	require.NoError(t, err)
	f := newHeaderArmingFixture(
		t,
		&fakeSlotProvider{slot: 600},
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.LocalVoteSafety = store
		},
	)
	keys := make([]*VoteSigningKey, 0, len(f.keys))
	for _, key := range f.keys {
		keys = append(keys, key)
	}
	require.NoError(t, f.mgr.ConfigureVotingKeys(keys))
	rival := lcommon.NewBlake2b256([]byte("already signed"))
	require.NoError(
		t,
		store.Reserve(keys[len(keys)-1].PublicKeyBytes(), 600, rival),
	)
	rb := lcommon.NewBlake2b256([]byte("rb"))
	eb := lcommon.NewBlake2b256([]byte("eb"))
	observeOnTimeAnnouncement(t, f, 600, rb, eb)
	f.mgr.HandleValidatedEndorserBlock(600, rb, eb)
	for id := range f.keys {
		require.Empty(t, f.mgr.VotesByIds([]lcommon.LeiosVoteId{
			{SlotNo: 600, VoterId: id},
		}))
	}
}

func TestLocalVoteSafetyStopDrainsReservations(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	entered := make(chan struct{})
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	defer release()
	var calls atomic.Int64
	store.syncDirectory = func(path string) error {
		calls.Add(1)
		if path == dir {
			close(entered)
			<-unblock
		}
		return fsyncdir.Sync(path)
	}
	f := newHeaderArmingFixture(
		t,
		&fakeSlotProvider{slot: 600},
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.LocalVoteSafety = store
		},
	)
	rb := lcommon.NewBlake2b256([]byte("rb"))
	eb := lcommon.NewBlake2b256([]byte("eb"))
	observeOnTimeAnnouncement(t, f, 600, rb, eb)
	emissionDone := make(chan struct{})
	go func() { f.mgr.HandleValidatedEndorserBlock(600, rb, eb); close(emissionDone) }()
	testutil.RequireReceive(
		t,
		entered,
		testutil.AsyncWait,
		"reservation reaches directory sync",
	)
	stopped := make(chan error, 1)
	go func() { stopped <- f.mgr.Stop() }()
	testutil.WaitForCondition(t, func() bool {
		f.mgr.mu.Lock()
		defer f.mgr.mu.Unlock()
		return !f.mgr.running
	}, testutil.AsyncWait, "Stop invalidates the old lifecycle")
	testutil.RequireNoReceive(
		t,
		stopped,
		50*time.Millisecond,
		"Stop cannot return before disk writes drain",
	)
	release()
	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			stopped,
			testutil.AsyncWait,
			"reservation drains",
		),
	)
	testutil.RequireReceive(
		t,
		emissionDone,
		testutil.AsyncWait,
		"old emission exits",
	)
	before := calls.Load()
	signature, ok := f.mgr.signLocalVote(
		&localVotePlan{rbHash: rb, record: announcementRecord{slot: 600}},
		localVoteCandidate{key: f.keys[headerArmingSeatedVoterId]},
	)
	require.False(t, ok)
	require.Nil(t, signature)
	require.Equal(
		t,
		before,
		calls.Load(),
		"old work must not start another filesystem operation",
	)
}

func TestLocalVoteSafetyBatchDeduplicatesCredentials(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	key, err := ParseVoteSigningKey(fmt.Sprintf("%064x", 1))
	require.NoError(t, err)
	pub := key.PublicKeyBytes()
	rb := lcommon.NewBlake2b256([]byte("rb"))
	require.NoError(t, store.ReserveBatch([][]byte{pub, pub, pub}, 600, rb))
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(
		t,
		files,
		2,
		"a repeated credential acquires and writes one lock/state pair",
	)
	replacement, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	require.ErrorIs(t, replacement.Reserve(pub, 599, rb), ErrLocalVoteConflict)
}

func TestLocalVoteSafetyPartialBatchWriteFailure(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	f := newManagerFixture(t, func(_ *managerFixture, cfg *VoteManagerConfig) {
		cfg.LocalVoteSafety = store
	})
	first, second := f.keys[0], f.keys[1]
	earlier := lcommon.NewBlake2b256([]byte("previously reserved"))
	require.NoError(t, store.Reserve(first.PublicKeyBytes(), 500, earlier))
	identity := sha256.Sum256(
		append(slices.Clone(store.network), second.PublicKeyBytes()...),
	)
	blocked := filepath.Join(dir, hex.EncodeToString(identity[:])+".state.tmp")
	require.NoError(t, os.Mkdir(blocked, 0o700))
	rb := lcommon.NewBlake2b256([]byte("new election"))
	candidates := []localVoteCandidate{{key: first}, {key: second}}
	plan := &localVotePlan{
		rbHash: rb, record: announcementRecord{slot: 600}, candidates: candidates,
	}
	signature, ok := f.mgr.signLocalVote(plan, candidates[0])
	require.False(t, ok)
	require.Nil(
		t,
		signature,
		"partial reservation failure must not sign any selected key",
	)
	require.False(t, plan.safetyReserved)
	replacement, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	require.ErrorIs(
		t,
		replacement.Reserve(first.PublicKeyBytes(), 499, earlier),
		ErrLocalVoteConflict,
	)
	require.ErrorIs(
		t,
		replacement.Reserve(first.PublicKeyBytes(), 600, earlier),
		ErrLocalVoteConflict,
	)
	require.NoError(t, replacement.Reserve(first.PublicKeyBytes(), 600, rb))
}
