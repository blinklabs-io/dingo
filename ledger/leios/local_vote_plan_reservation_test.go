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
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

type singleReservationStore struct {
	inner *FileLocalVoteSafety
	calls atomic.Int64
}

func (s *singleReservationStore) Reserve(
	key []byte, slot uint64, rb lcommon.Blake2b256,
) error {
	s.calls.Add(1)
	return s.inner.Reserve(key, slot, rb)
}

type contendedBatchStore struct {
	singleReservationStore
	batchCalls atomic.Int64
}

func (s *contendedBatchStore) ReserveBatch(
	keys [][]byte, slot uint64, rb lcommon.Blake2b256,
) error {
	if s.batchCalls.Add(1) == 1 {
		return errors.New("lock local leios signing state: contended")
	}
	return s.inner.ReserveBatch(keys, slot, rb)
}

func allFixtureVotingKeys(f *managerFixture) []*VoteSigningKey {
	keys := make([]*VoteSigningKey, 0, len(f.keys))
	for _, key := range f.keys {
		keys = append(keys, key)
	}
	return keys
}

func requireNoFixtureVotes(t *testing.T, f *managerFixture, slot uint64) {
	t.Helper()
	for id := range f.keys {
		require.Empty(t, f.mgr.VotesByIds([]lcommon.LeiosVoteId{
			{SlotNo: slot, VoterId: id},
		}), "voter %d", id)
	}
}

func TestLocalVoteSafetyFailedBatchRefusesWholePlan(t *testing.T) {
	t.Parallel()
	inner, err := NewFileLocalVoteSafety(t.TempDir(), []byte("genesis"))
	require.NoError(t, err)
	store := &contendedBatchStore{singleReservationStore: singleReservationStore{inner: inner}}
	f := newHeaderArmingFixture(
		t,
		&fakeSlotProvider{slot: 600},
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.LocalVoteSafety = store
		},
	)
	require.NoError(t, f.mgr.ConfigureVotingKeys(allFixtureVotingKeys(f)))
	rb := lcommon.NewBlake2b256([]byte("rb"))
	eb := lcommon.NewBlake2b256([]byte("eb"))
	observeOnTimeAnnouncement(t, f, 600, rb, eb)
	f.mgr.HandleValidatedEndorserBlock(600, rb, eb)
	require.Equal(t, int64(1), store.batchCalls.Load())
	requireNoFixtureVotes(t, f, 600)
}

func TestLocalVoteSafetyMultiSeatPlanRequiresBatchStore(t *testing.T) {
	t.Parallel()
	inner, err := NewFileLocalVoteSafety(t.TempDir(), []byte("genesis"))
	require.NoError(t, err)
	store := &singleReservationStore{inner: inner}
	f := newHeaderArmingFixture(
		t,
		&fakeSlotProvider{slot: 600},
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.LocalVoteSafety = store
		},
	)
	require.NoError(t, f.mgr.ConfigureVotingKeys(allFixtureVotingKeys(f)))
	rb := lcommon.NewBlake2b256([]byte("rb"))
	eb := lcommon.NewBlake2b256([]byte("eb"))
	observeOnTimeAnnouncement(t, f, 600, rb, eb)
	f.mgr.HandleValidatedEndorserBlock(600, rb, eb)
	require.Zero(t, store.calls.Load())
	requireNoFixtureVotes(t, f, 600)
}

func TestLocalVoteSafetyRejectsDanglingStateLink(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	key, err := ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	pub := key.PublicKeyBytes()
	identity := sha256.Sum256(append(slices.Clone(store.network), pub...))
	statePath := filepath.Join(dir, hex.EncodeToString(identity[:])+".state")
	if err := os.Symlink(filepath.Join(dir, "missing"), statePath); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	rb := lcommon.NewBlake2b256([]byte("rb"))
	require.Error(t, store.Reserve(pub, 600, rb))
	info, err := os.Lstat(statePath)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink, "state link is retained")
}
