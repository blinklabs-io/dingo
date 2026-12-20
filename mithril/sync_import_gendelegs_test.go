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
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/ledgerstate"
	"github.com/stretchr/testify/require"
)

// TestImportPreparedLedgerStateRefusesRedelegatedGenesisKeys pins that a
// prepared pre-Conway state whose genesis delegates are not the Shelley
// genesis ones is refused as unimportable, before anything is written, so a
// fresh bootstrap replays it instead.
func TestImportPreparedLedgerStateRefusesRedelegatedGenesisKeys(t *testing.T) {
	t.Parallel()
	prepared := &preparedLedgerStateImport{
		state: &ledgerstate.RawLedgerState{
			EraIndex: ledgerstate.EraBabbage,
			Tip:      &ledgerstate.SnapshotTip{},
			GenDelegs: map[string]ledgerstate.GenesisDelegate{
				"aa": {Delegate: []byte{1}, VRF: []byte{2}},
			},
		},
	}
	// A nil database and node config: the refusal must come before either is
	// touched.
	_, _, err := importPreparedLedgerState(
		context.Background(), nil, slog.Default(), nil, &BootstrapResult{},
		prepared, false, nil, nil,
	)
	require.ErrorIs(t, err, ledgerstate.ErrPreConwaySnapshotUnsupported)
	require.ErrorContains(t, err, "genesis delegates differ")
}

// A node-managed snapshot restore refuses a Babbage state whose genesis
// delegates are not the Shelley genesis ones before its first write, as it
// refuses any other unimportable pre-Conway state, so no interrupted restore
// is left for the next start to resume.
func TestSnapshotBackfillRefusesRedelegatedGenesisKeysBeforeWriting(
	t *testing.T,
) {
	t.Parallel()
	opts := v2FixtureOptions{
		immutableFileNumber: 9,
		validAllImmutables:  true,
		chunkSlots:          snapshotChunkSlots,
	}
	chain := readStreamChain(t, opts)
	ledger := chain.last[opts.immutableFileNumber]
	opts.ancillaryLedgerState = babbageLedgerState(
		t, ledger.Slot, ledger.Hash, true,
	)
	opts.ancillaryLedgerSlot = ledger.Slot
	f := snapshotFixture{
		v2Fixture: newV2Fixture(t, opts),
		chain:     chain,
		ledger:    ledger,
	}
	db := newSyncModeTestDB(t)

	_, err := RunSnapshotBackfill(t.Context(), f.config(t, db, 150))
	require.ErrorIs(t, err, ledgerstate.ErrPreConwaySnapshotUnsupported)
	require.ErrorContains(t, err, "genesis delegates differ")
	requireEmptyDB(t, db)
}

// A pre-Conway state with no genesis delegates needs no Shelley genesis to
// compare with: it is refused without one only when it has delegates.
func TestRequireGenesisDelegatesEmptyWithoutNodeConfig(t *testing.T) {
	t.Parallel()
	state := &ledgerstate.RawLedgerState{
		EraIndex:  ledgerstate.EraBabbage,
		GenDelegs: map[string]ledgerstate.GenesisDelegate{},
	}
	require.NoError(t, requireGenesisDelegates(state, nil))
	state.GenDelegs["aa"] = ledgerstate.GenesisDelegate{
		Delegate: []byte{1}, VRF: []byte{2},
	}
	require.ErrorIs(
		t, requireGenesisDelegates(state, nil),
		ledgerstate.ErrPreConwaySnapshotUnsupported,
	)
}
