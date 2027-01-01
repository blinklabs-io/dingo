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

package badgerutxo

import (
	"testing"

	"github.com/blinklabs-io/dingo/internal/diskspace"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestApplyRefusedBelowDiskReserve(t *testing.T) {
	t.Parallel()
	store, err := Open(t.TempDir(), WithMemTableSize(8<<20))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	store.availableBytes = func(string) (uint64, error) { return 0, nil }

	tip := ocommon.Point{Slot: 1, Hash: make([]byte, 32)}
	_, err = store.ApplyBatch(&tip, []Change{{Point: tip}})
	require.ErrorIs(t, err, diskspace.ErrFull)
	_, found, err := store.Tip()
	require.NoError(t, err)
	require.False(t, found, "a refused batch writes nothing")
}

// A write through a snapshot is refused as read-only whatever the free space.
func TestSnapshotApplyReadOnlyBelowDiskReserve(t *testing.T) {
	t.Parallel()
	store, err := Open(t.TempDir(), WithMemTableSize(8<<20))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	snap, err := store.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	snap.availableBytes = func(string) (uint64, error) { return 0, nil }

	tip := ocommon.Point{Slot: 1, Hash: make([]byte, 32)}
	_, err = snap.ApplyBatch(&tip, []Change{{Point: tip}})
	require.ErrorIs(t, err, ErrSnapshotReadOnly)
}
