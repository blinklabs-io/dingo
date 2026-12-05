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

package badgerutxo_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// A bootstrap that fails after it has started replacing the contents must
// not leave them looking current: the store has no tip and reports itself
// stale, so the caller rebuilds it instead of trusting a partial set.
func TestBootstrapFailureLeavesTheStoreStale(t *testing.T) {
	t.Parallel()

	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(10, 0x01), out(0x11, 0), out(0x12, 0))
	stale, err := s.Stale()
	require.NoError(t, err)
	require.False(t, stale)

	feedErr := errors.New("feed failed")
	err = s.Bootstrap(point(20, 0x02),
		func(put func(badgerutxo.Output) error) error {
			if err := put(out(0x21, 0)); err != nil {
				return err
			}
			return feedErr
		},
	)
	require.ErrorIs(t, err, feedErr)

	stale, err = s.Stale()
	require.NoError(t, err)
	require.True(t, stale, "a failed bootstrap left the format marker")
	requireBootstrapIncomplete(t, s)
}

// A bootstrap that stops after its new contents are written, before the
// final transaction records the tip, must not pair them with the old tip or
// format marker: the store is stale, and after a restart it still has no
// tip, which the live UTxO set rebuilds from.
func TestBootstrapStoppedAfterFlushLeavesNoTip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	const valueLogSize = 1 << 20
	s, err := badgerutxo.OpenWithBadgerOptionsForTest(
		badger.DefaultOptions(dir).WithLogger(nil).
			WithMemTableSize(8 << 20).WithValueLogFileSize(valueLogSize).
			WithSyncWrites(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		if s != nil {
			require.NoError(t, s.Close())
		}
	})
	oldOutput := out(0x11, 0)
	newOutput := out(0x21, 0)
	bootstrap(t, s, point(10, 0x01), oldOutput, out(0x12, 0))

	// The replacement rows fit, but Badger rejects the encoded tip in the
	// last transaction. This leaves the committed rows in place.
	retryTip := point(20, 0x02)
	oversizedTip := retryTip
	oversizedTip.Hash = make([]byte, valueLogSize)
	err = s.Bootstrap(oversizedTip,
		func(put func(badgerutxo.Output) error) error {
			return put(newOutput)
		},
	)
	require.ErrorContains(t, err, fmt.Sprintf("exceeded %d limit", valueLogSize))
	requireBootstrapIncomplete(t, s)
	requireUnpublishedBootstrapRows(t, s, oldOutput.Ref, newOutput)
	require.NoError(t, s.Close())
	s = nil

	s = open(t, dir)
	requireBootstrapIncomplete(t, s)
	requireUnpublishedBootstrapRows(t, s, oldOutput.Ref, newOutput)
	_, err = s.Count()
	require.ErrorIs(t, err, badgerutxo.ErrBootstrapIncomplete,
		"an unfinished bootstrap must not read as an empty set")
	_, err = s.Apply(point(21, 0x03), nil, nil)
	require.ErrorIs(t, err, badgerutxo.ErrBootstrapIncomplete)

	// Bootstrapping again, as the restart does, finishes it.
	bootstrap(t, s, retryTip, newOutput)
	tip, found, err := s.Tip()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, retryTip, tip)
	incomplete, err := s.BootstrapIncomplete()
	require.NoError(t, err)
	require.False(t, incomplete)
	n, err := s.Count()
	require.NoError(t, err)
	require.Equal(t, uint64(1), n)
	requireLive(t, s, true, newOutput.Ref)
	requireLive(t, s, false, oldOutput.Ref)
}

func requireUnpublishedBootstrapRows(
	t *testing.T, s *badgerutxo.Store, oldRef badgerutxo.Ref, newOutput badgerutxo.Output,
) {
	t.Helper()
	stored, found, err := s.RawValueForTest(append([]byte{badgerutxo.UTxOTag}, newOutput.Ref[:]...))
	require.NoError(t, err)
	require.True(t, found, "replacement row was not committed")
	require.Equal(t, newOutput.Cbor, stored)
	_, found, err = s.RawValueForTest(append([]byte{badgerutxo.UTxOTag}, oldRef[:]...))
	require.NoError(t, err)
	require.False(t, found, "old row was not removed")
	found, err = s.RawTipPresentForTest()
	require.NoError(t, err)
	require.False(t, found, "replacement rows kept the old tip")
	_, found, _, err = s.FormatVersion()
	require.NoError(t, err)
	require.False(t, found, "replacement rows kept the old format marker")
}

// requireBootstrapIncomplete requires every read of a store whose bootstrap
// did not finish to fail closed, and Stale to report it.
func requireBootstrapIncomplete(t *testing.T, s *badgerutxo.Store) {
	t.Helper()
	incomplete, err := s.BootstrapIncomplete()
	require.NoError(t, err)
	require.True(t, incomplete)
	stale, err := s.Stale()
	require.NoError(t, err)
	require.True(t, stale)
	_, _, err = s.Tip()
	require.ErrorIs(t, err, badgerutxo.ErrBootstrapIncomplete)
	_, err = s.Count()
	require.ErrorIs(t, err, badgerutxo.ErrBootstrapIncomplete)
	_, _, err = s.Get(out(0x21, 0).Ref)
	require.ErrorIs(t, err, badgerutxo.ErrBootstrapIncomplete)
	view, err := s.AsOf(point(20, 0x02))
	if err == nil {
		_, _, err = view.Get(out(0x21, 0).Ref)
		view.Close()
	}
	require.ErrorIs(t, err, badgerutxo.ErrBootstrapIncomplete, "AsOf reads an unfinished bootstrap")
	s.SetAnchor(point(20, 0x02))
	view, err = s.AnchorView()
	if err == nil {
		_, _, err = view.Get(out(0x21, 0).Ref)
		view.Close()
	}
	require.ErrorIs(t, err, badgerutxo.ErrBootstrapIncomplete, "AnchorView reads an unfinished bootstrap")
}

// A bootstrap replaces the whole set, so the genesis key delegations and MIR
// certificates the old contents held, and the marker that says they are
// complete, must go with them.
func TestBootstrapClearsGenesisDelegationsAndMIRCertificates(t *testing.T) {
	t.Parallel()

	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(10, 0x01), out(0x11, 0))
	require.NoError(t, s.LoadGenesisMIR(func(put func(k, v []byte) error) error {
		if err := put([]byte("G0000000000000000"), []byte{1}); err != nil {
			return err
		}
		return put([]byte("M0000000000000000"), []byte{1})
	}))
	loaded, err := s.GenesisMIRLoaded()
	require.NoError(t, err)
	require.True(t, loaded)
	_, ok, err := s.Row([]byte("G0000000000000000"))
	require.NoError(t, err)
	require.True(t, ok)

	bootstrap(t, s, point(20, 0x02), out(0x21, 0))

	loaded, err = s.GenesisMIRLoaded()
	require.NoError(t, err)
	require.False(t, loaded, "the marker survived the bootstrap")
	for _, k := range []string{"G0000000000000000", "M0000000000000000"} {
		_, ok, err = s.Row([]byte(k))
		require.NoError(t, err)
		require.False(t, ok, "row %q survived the bootstrap", k)
	}
}

// A set refuses a key that is neither a genesis delegation nor a MIR
// certificate, and is not marked loaded by the failed load.
func TestLoadGenesisMIRRejectsAForeignKey(t *testing.T) {
	t.Parallel()

	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	err := s.LoadGenesisMIR(func(put func(k, v []byte) error) error {
		return put([]byte("y0000000000000000"), []byte{1})
	})
	require.Error(t, err)
	loaded, err := s.GenesisMIRLoaded()
	require.NoError(t, err)
	require.False(t, loaded)
}
