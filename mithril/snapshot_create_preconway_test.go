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

package mithril

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/ledgerstate"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// eraLedgerState is a ledger state whose current era is eraIndex and whose
// NewEpochState carries epoch. Its era payload past the epoch is not a real
// one, so only a reader that stops at the epoch can accept it.
func eraLedgerState(t *testing.T, eraIndex int, epoch any) []byte {
	t.Helper()
	bound := []any{uint64(0), uint64(0), uint64(0)}
	emptyMap := map[uint64]uint64{}
	nes := []any{epoch, emptyMap, emptyMap, []any{uint64(0)}}
	tip := []any{[]any{uint64(1000), uint64(1), make([]byte, 32)}}
	eraState := []any{tip, nes, []any{}}
	telescope := []any{}
	for range eraIndex {
		telescope = append(telescope, []any{bound, bound})
	}
	telescope = append(telescope, []any{bound, eraState})
	data, err := cbor.Encode([]any{telescope, []any{[]any{}, []any{}}})
	require.NoError(t, err)
	return data
}

func writeLedgerState(t *testing.T, db string, state []byte) {
	t.Helper()
	require.NoError(t, os.WriteFile(
		filepath.Join(db, "ledger", "100", "state"), state, 0o640,
	))
}

func TestCreateSnapshotAcceptsPreConwayLedgerState(t *testing.T) {
	t.Parallel()
	for eraIndex := ledgerstate.EraShelley; eraIndex < ledgerstate.EraConway; eraIndex++ {
		t.Run(ledgerstate.EraName(eraIndex), func(t *testing.T) {
			t.Parallel()
			db := newCardanoDB(t, 3)
			writeLedgerState(t, db, eraLedgerState(t, eraIndex, 42))
			_, key := newSigningKey(t)
			store, _ := newLocalStore(t)
			artifact, err := CreateSnapshot(
				context.Background(), newSnapshotConfig(t, db, store, key),
			)
			require.NoError(t, err)
			require.Equal(t, uint64(42), artifact.Beacon.Epoch)
		})
	}
}

func TestCreateSnapshotRefusesUnreadableLedgerState(t *testing.T) {
	t.Parallel()
	byron := eraLedgerState(t, ledgerstate.EraByron, 42)
	cases := map[string][]byte{
		"byron":      byron,
		"garbage":    {0xff},
		"truncated":  byron[:len(byron)/2],
		"no epoch":   preConwayLedgerState(t),
		"empty file": {},
		"null epoch": eraLedgerState(t, ledgerstate.EraBabbage, nil),
		"undefined epoch": eraLedgerState(
			t, ledgerstate.EraBabbage, cbor.RawMessage{0xf7},
		),
	}
	for name, state := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newCardanoDB(t, 3)
			writeLedgerState(t, db, state)
			_, key := newSigningKey(t)
			store, _ := newLocalStore(t)
			_, err := CreateSnapshot(
				context.Background(), newSnapshotConfig(t, db, store, key),
			)
			require.ErrorContains(t, err, "parsing ledger state")
		})
	}
}
