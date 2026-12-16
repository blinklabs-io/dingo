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

package ledger_test

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

func init() {
	ledger.OpenLiveSetForTest = func(t testing.TB, db *database.Database) ledger.UtxoSetWriter {
		t.Helper()
		return livesettest.OpenLedgerDB(t, db)
	}
	ledger.CountAccountLoadsForTest = func(set ledger.UtxoSetWriter) (ledger.UtxoSetWriter, *atomic.Uint64) {
		loads := new(atomic.Uint64)
		return &accountCountSet{Set: set.(*utxoset.Set), loads: loads}, loads
	}
	ledger.DRepSumForbiddenForTest = func(set ledger.UtxoSetWriter) ledger.UtxoSetWriter {
		return &noDRepSumSet{Set: set.(*utxoset.Set)}
	}
	ledger.StateFloorForTest = func(
		set ledger.UtxoSetWriter, floor uint64,
	) ledger.UtxoSetWriter {
		return &stateFloorSet{Set: set.(*utxoset.Set), floor: floor}
	}
	ledger.LiveSetOfForTest = func(db *database.Database) (ledger.UtxoSetWriter, bool) {
		set, ok := livesettest.LedgerDBOf(db)
		return set, ok
	}
	ledger.AdoptLiveSetForTest = func(
		t testing.TB, db *database.Database, set ledger.UtxoSetWriter,
	) {
		t.Helper()
		inner, ok := set.(*utxoset.Set)
		if !ok {
			// A test's wrapper around the set it observes or fails.
			inner = set.(interface{ Inner() *utxoset.Set }).Inner()
		}
		livesettest.AdoptLedgerDB(t, db, inner)
	}
	ledger.OpenLiveSetAtForTest = func(
		t testing.TB, db *database.Database, dataDir string,
	) (ledger.UtxoSetWriter, func() error) {
		t.Helper()
		set := livesettest.OpenLedgerDBAt(t, db, dataDir)
		return set, func() error { return livesettest.CloseLedgerDB(db) }
	}
	ledger.ObserveLiveSetCommitsForTest = func(
		set ledger.UtxoSetWriter, afterCommit func(),
	) ledger.UtxoSetWriter {
		return &observedLedgerSet{Set: set.(*utxoset.Set), afterCommit: afterCommit}
	}
	ledger.WithholdBoundaryWritesForTest = func(
		set ledger.UtxoSetWriter, observe func(models.GovernanceBoundarySnapshot),
	) (ledger.UtxoSetWriter, func()) {
		wrapped := &boundaryCaptureSet{Set: set.(*utxoset.Set), observe: observe}
		wrapped.withhold.Store(true)
		return wrapped, func() { wrapped.withhold.Store(false) }
	}
}

type boundaryCaptureSet struct {
	*utxoset.Set
	withhold atomic.Bool
	observe  func(models.GovernanceBoundarySnapshot)
}

func (s *boundaryCaptureSet) ApplyLedgerChanges(
	tip *ocommon.Point, changes ledger.LedgerChanges,
) error {
	if !s.withhold.Load() {
		return s.Set.ApplyLedgerChanges(tip, changes)
	}
	snapshots := changes.GovernanceBoundaries
	changes.GovernanceBoundaries = nil
	if err := s.Set.ApplyLedgerChanges(tip, changes); err != nil {
		return err
	}
	for _, snapshot := range snapshots {
		s.observe(snapshot)
	}
	return nil
}

type observedLedgerSet struct {
	*utxoset.Set
	afterCommit func()
}

func (s *observedLedgerSet) ApplyLedgerChanges(
	tip *ocommon.Point, changes ledger.LedgerChanges,
) error {
	if err := s.Set.ApplyLedgerChanges(tip, changes); err != nil {
		return err
	}
	s.afterCommit()
	return nil
}

// stateFloorSet reports the state journal as not reaching a slot below floor.
type stateFloorSet struct {
	*utxoset.Set
	floor uint64
}

func (s *stateFloorSet) Inner() *utxoset.Set { return s.Set }

func (s *stateFloorSet) StateReachesSlot(slot uint64) error {
	if slot+1 < s.floor {
		return fmt.Errorf(
			"%w: state journal floor %d", ledger.ErrLedgerStateAsOfUnavailable,
			s.floor,
		)
	}
	return s.Set.StateReachesSlot(slot)
}

func (s *stateFloorSet) SnapshotUtxoSet() (ledger.UtxoSetWriter, func(), error) {
	view, release, err := s.Set.SnapshotUtxoSet()
	if err != nil {
		return nil, nil, err
	}
	return &stateFloorSet{Set: view.(*utxoset.Set), floor: s.floor}, release, nil
}

// noDRepSumSet fails the read a DRep power sum makes of the delegators of a
// DRep, which a power answered from the maintained totals never makes.
type noDRepSumSet struct{ *utxoset.Set }

func (s *noDRepSumSet) Inner() *utxoset.Set { return s.Set }

func (s *noDRepSumSet) AccountsByDrep(
	uint64, []byte,
) ([]models.StakeCredentialRef, error) {
	return nil, errors.New("DRep power summed from the delegators")
}

func (s *noDRepSumSet) SnapshotUtxoSet() (ledger.UtxoSetWriter, func(), error) {
	view, release, err := s.Set.SnapshotUtxoSet()
	if err != nil {
		return nil, nil, err
	}
	return &noDRepSumSet{Set: view.(*utxoset.Set)}, release, nil
}

// accountCountSet counts the account loads made through it and its views.
type accountCountSet struct {
	*utxoset.Set
	loads *atomic.Uint64
}

func (s *accountCountSet) Inner() *utxoset.Set { return s.Set }

func (s *accountCountSet) Account(
	tag uint8, key []byte,
) (*models.Account, error) {
	s.loads.Add(1)
	return s.Set.Account(tag, key)
}

func (s *accountCountSet) AccountAt(
	tag uint8, key []byte, slot uint64,
) (*models.Account, error) {
	s.loads.Add(1)
	return s.Set.AccountAt(tag, key, slot)
}

func (s *accountCountSet) SnapshotUtxoSet() (ledger.UtxoSetWriter, func(), error) {
	view, release, err := s.Set.SnapshotUtxoSet()
	if err != nil {
		return nil, nil, err
	}
	return &accountCountSet{Set: view.(*utxoset.Set), loads: s.loads}, release, nil
}
