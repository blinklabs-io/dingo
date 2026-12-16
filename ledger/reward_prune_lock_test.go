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
	"context"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// prunableSet is a live set holding reward rows per epoch that deletes them
// a bounded piece at a time, as the store's transactions do. Before each
// piece it tries to take the ledger's apply lock for reading, as a header
// read does, and records whether it could.
type prunableSet struct {
	mu         sync.Mutex
	rows       map[uint64]int
	pieceSize  int
	ls         *LedgerState
	pieces     int
	blocked    int
	pruneCalls []uint64
	// stagedBelow records each prune the commit applies and stagedPieces
	// the pieces those prunes deleted.
	stagedBelow  []uint64
	stagedPieces int
}

func (*prunableSet) ApplyUtxoChanges(*ocommon.Point, []UtxoEvent) error {
	return nil
}

// deleteBelow removes the rows of every epoch below below, one piece at a
// time.
func (s *prunableSet) deleteBelow(below uint64) {
	for {
		s.mu.Lock()
		var epoch uint64
		found := false
		for e, n := range s.rows {
			if e < below && n > 0 && (!found || e < epoch) {
				epoch, found = e, true
			}
		}
		if !found {
			s.mu.Unlock()
			return
		}
		s.pieces++
		if s.ls.utxoSetApplyMu.TryRLock() {
			s.ls.utxoSetApplyMu.RUnlock()
		} else {
			s.blocked++
		}
		s.rows[epoch] -= min(s.pieceSize, s.rows[epoch])
		s.mu.Unlock()
	}
}

func (s *prunableSet) ApplyLedgerChanges(
	_ *ocommon.Point,
	lc LedgerChanges,
) error {
	for _, c := range lc.RewardInputs {
		if c.Kind == RewardInputPrune {
			s.stagedPrune(c.PruneBelow)
		}
	}
	for _, c := range lc.RewardDerived {
		if c.Kind == RewardDerivedPrune {
			s.stagedPrune(c.PruneBelow)
		}
	}
	return nil
}

// stagedPrune applies a prune of the commit, recording it and the pieces it
// deleted.
func (s *prunableSet) stagedPrune(below uint64) {
	s.mu.Lock()
	s.stagedBelow = append(s.stagedBelow, below)
	before := s.pieces
	s.mu.Unlock()
	s.deleteBelow(below)
	s.mu.Lock()
	s.stagedPieces += s.pieces - before
	s.mu.Unlock()
}

// PruneRewardRowsBefore is the set's own prune, which takes no ledger lock.
func (s *prunableSet) PruneRewardRowsBefore(
	_ context.Context,
	below uint64,
) error {
	s.mu.Lock()
	s.pruneCalls = append(s.pruneCalls, below)
	s.mu.Unlock()
	s.deleteBelow(below)
	return nil
}

// The prune that follows an epoch transition holds the lock header
// verification reads under only between the pieces it deletes, never across
// one, and leaves the rows of the retention window as they were.
func TestRewardStatePruneDoesNotHoldApplyLockAcrossRowDeletion(t *testing.T) {
	t.Parallel()
	set := &prunableSet{
		rows:      map[uint64]int{1: 10, 2: 7, 3: 5, 4: 9, 5: 4},
		pieceSize: 3,
	}
	ls := &LedgerState{
		config: LedgerStateConfig{UtxoSet: set, Logger: testLogger()},
	}
	set.ls = ls
	var db ledgerdb.LedgerDB = stagingLedgerDB{ls: ls}

	require.NoError(t, db.DeleteRewardStateBeforeEpoch(
		context.Background(), 4, nil,
	))

	set.mu.Lock()
	defer set.mu.Unlock()
	require.Greater(t, set.pieces, 3, "the prune runs in several pieces")
	require.Zero(
		t, set.blocked,
		"a header read could not take the apply lock during %d of %d pieces",
		set.blocked, set.pieces,
	)
	require.Equal(
		t,
		map[uint64]int{1: 0, 2: 0, 3: 0, 4: 9, 5: 4},
		set.rows,
		"rows below the prune epoch go and the retention window stays",
	)
	require.Equal(t, []uint64{4}, set.pruneCalls)
	require.Equal(
		t, []uint64{4, 4}, set.stagedBelow,
		"the commit's prune of the stake inputs and derived rows applies",
	)
	require.Zero(
		t, set.stagedPieces,
		"the commit's prune finds the rows already gone",
	)
}
