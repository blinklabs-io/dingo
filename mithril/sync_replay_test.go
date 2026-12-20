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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledgerstate"
	"github.com/blinklabs-io/gouroboros/cbor"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// preConwayLedgerState is a ledger state whose current era is Babbage. The
// import refuses it by era before decoding any era state, so the payload does
// not need to be a real one.
func preConwayLedgerState(t *testing.T) []byte {
	t.Helper()
	bound := []any{uint64(0), uint64(0), uint64(0)}
	eraState := []any{uint64(0)}
	telescope := []any{}
	for range ledgerstate.EraBabbage {
		telescope = append(telescope, []any{bound, bound})
	}
	telescope = append(telescope, []any{bound, eraState})
	data, err := cbor.Encode([]any{telescope, []any{[]any{}, []any{}}})
	require.NoError(t, err)
	return data
}

type replayFixtureOptions struct {
	state []byte
	// stateSlot is the slot directory the state is packaged under; zero
	// means 1000, the certified ImmutableDB tip.
	stateSlot uint64
	// keepChunks selects a database that adopts the chunk files, as a node
	// without history expiry does.
	keepChunks bool
	// genDelegs, when set, is the Shelley genesis genDelegs of the node
	// configuration; the default is none.
	genDelegs map[string]any
	replay    func(
		ctx context.Context,
		db *database.Database,
		dir string,
		imm *immutable.ImmutableDb,
	) error
}

// syncOverRefusedState runs the real Sync over a verified snapshot whose
// ancillary ledger state is state, with the given replay hook.
func syncOverRefusedState(
	t *testing.T,
	opts replayFixtureOptions,
) (SyncConfig, SyncResult, error) {
	t.Helper()
	stateSlot := opts.stateSlot
	if stateSlot == 0 {
		stateSlot = 1000
	}
	fixture := newV2Fixture(t, v2FixtureOptions{
		validImmutable:       true,
		ancillaryLedgerState: opts.state,
		ancillaryLedgerSlot:  stateSlot,
	})
	nodeCfg := testNodeConfigWithMithrilKeys(
		t, fixture.genesisVKey, fixture.ancillaryVKey,
	)
	if opts.genDelegs != nil {
		require.NoError(t, nodeCfg.LoadShelleyGenesisFromReader(
			bytes.NewReader(testShelleyGenesisJSON(t, map[string]any{
				"epochLength":      2000,
				"slotLength":       1,
				"activeSlotsCoeff": 0.05,
				"securityParam":    2160,
				"genDelegs":        opts.genDelegs,
			})),
		))
	}
	cfg := SyncConfig{
		UtxoSet:           newSyncTestSet(t),
		Network:           "preprod",
		DataDir:           t.TempDir(),
		CardanoNodeConfig: nodeCfg,
		Backend:           BackendV2,
		AggregatorURL:     fixture.server.URL,
		AllowInsecureHTTP: true,
		VerifyCertChain:   true,
		CleanupAfterLoad:  false,
		KeepChunks:        opts.keepChunks,
		StoragePlugins:    testStoragePlugins(),
		DatabaseWorkers:   1,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		ReplayLedger:      opts.replay,
	}
	result, err := Sync(context.Background(), cfg)
	return cfg, result, err
}

// stubReplay stands in for the ImmutableDB replay: it records its arguments
// and leaves the ledger tip where a complete replay would.
func stubReplay(
	t *testing.T,
	calls *int,
	dirs *[]string,
	tipSlot uint64,
) func(
	context.Context, *database.Database, string, *immutable.ImmutableDb,
) error {
	_, certifiedHash := validImmutableFiles(t, 1000)
	return func(
		_ context.Context,
		db *database.Database,
		dir string,
		_ *immutable.ImmutableDb,
	) error {
		*calls++
		*dirs = append(*dirs, dir)
		return db.SetTip(ochainsync.Tip{
			Point:       ocommon.NewPoint(tipSlot, certifiedHash),
			BlockNumber: 2,
		}, nil)
	}
}

func openReplayedDB(t *testing.T, cfg SyncConfig) *database.Database {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: cfg.DataDir, StorageMode: "core", Logger: cfg.Logger,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(db) })
	return db
}

func TestSyncReplaysLedgerWhenStateIsPreConway(t *testing.T) {
	t.Parallel()
	for _, keepChunks := range []bool{false, true} {
		name := "history expiry"
		if keepChunks {
			name = "chunk files kept"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var calls int
			var dirs []string
			cfg, result, err := syncOverRefusedState(t, replayFixtureOptions{
				state:      preConwayLedgerState(t),
				keepChunks: keepChunks,
				replay:     stubReplay(t, &calls, &dirs, 1000),
			})
			require.NoError(t, err,
				"a refused pre-Conway state must fall back to a replay")
			require.Equal(t, 1, calls)
			require.Equal(t, uint64(1000), result.LedgerSlot)
			require.NotNil(t, result.Snapshot)
			require.True(t, hasChunkFiles(dirs[0]),
				"the replay must be given the verified immutable files")

			if keepChunks {
				return
			}
			db := openReplayedDB(t, cfg)
			status, err := db.GetChainState("sync_status", nil)
			require.NoError(t, err)
			require.Empty(t, status, "a completed bootstrap clears sync_status")
			boundary, err := db.MithrilTrustBoundarySlotStrict(nil)
			require.NoError(t, err)
			require.Zero(t, boundary,
				"a replayed ledger trusts no snapshot state")
			tip, err := db.GetTip(nil)
			require.NoError(t, err)
			require.Equal(t, uint64(1000), tip.Point.Slot)
		})
	}
}

// A snapshot packages its newest ledger state with the open immutable trio,
// so the state can lie past the certified tip. A pre-Conway state is never
// imported, so its position does not matter and the ledger is replayed.
func TestSyncReplaysLedgerWhenPreConwayStateIsPastTheTip(t *testing.T) {
	t.Parallel()
	var calls int
	var dirs []string
	_, result, err := syncOverRefusedState(t, replayFixtureOptions{
		state:     preConwayLedgerState(t),
		stateSlot: 2000,
		replay:    stubReplay(t, &calls, &dirs, 1000),
	})
	require.NoError(t, err,
		"a pre-Conway state past the tip must fall back to a replay")
	require.Equal(t, 1, calls)
	require.Equal(t, uint64(1000), result.LedgerSlot)
}

func TestSyncPreConwayStatePastTheTipStaysRefusedWithoutReplay(t *testing.T) {
	t.Parallel()
	_, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state:     preConwayLedgerState(t),
		stateSlot: 2000,
	})
	require.ErrorIs(t, err, ledgerstate.ErrPreConwaySnapshotUnsupported)
	require.ErrorIs(t, err, ErrLedgerStateTooRecent)
}

func TestSyncConwayStatePastTheTipIsNotReplayed(t *testing.T) {
	t.Parallel()
	_, certifiedHash := validImmutableFiles(t, 1000)
	var calls int
	var dirs []string
	_, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state:     minimalLedgerState(t, 2000, certifiedHash),
		stateSlot: 2000,
		replay:    stubReplay(t, &calls, &dirs, 1000),
	})
	require.ErrorIs(t, err, ErrLedgerStateTooRecent)
	require.NotErrorIs(t, err, ledgerstate.ErrPreConwaySnapshotUnsupported)
	require.Zero(t, calls, "a Conway state past the tip is refused, not replayed")
}

func TestSyncPreConwayStateStaysRefusedWithoutReplay(t *testing.T) {
	t.Parallel()
	_, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state: preConwayLedgerState(t),
	})
	require.ErrorIs(t, err, ledgerstate.ErrPreConwaySnapshotUnsupported)
}

func TestSyncDoesNotReplayOtherLedgerStateFailures(t *testing.T) {
	t.Parallel()
	var calls int
	var dirs []string
	_, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state:  []byte{0xff},
		replay: stubReplay(t, &calls, &dirs, 1000),
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, ledgerstate.ErrPreConwaySnapshotUnsupported)
	require.Zero(t, calls, "only a pre-Conway state is replaced by a replay")
}

func TestSyncReplayFailureLeavesTheSyncResumable(t *testing.T) {
	t.Parallel()
	failure := errors.New("replay failed")
	cfg, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state: preConwayLedgerState(t),
		replay: func(
			context.Context, *database.Database, string, *immutable.ImmutableDb,
		) error {
			return failure
		},
	})
	require.ErrorIs(t, err, failure)
	db := openReplayedDB(t, cfg)
	status, err := db.GetChainState("sync_status", nil)
	require.NoError(t, err)
	require.Equal(t, syncStatusInProgress, status)
}

// TestSyncReplayResumesAfterAFailedReplay pins the log line's promise: a
// re-run after a failed replay replays again and completes.
func TestSyncReplayResumesAfterAFailedReplay(t *testing.T) {
	t.Parallel()
	failure := errors.New("replay failed")
	cfg, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state: preConwayLedgerState(t),
		replay: func(
			context.Context, *database.Database, string, *immutable.ImmutableDb,
		) error {
			return failure
		},
	})
	require.ErrorIs(t, err, failure)

	var calls int
	var dirs []string
	cfg.ReplayLedger = stubReplay(t, &calls, &dirs, 1000)
	result, err := Sync(context.Background(), cfg)
	require.NoError(t, err, "a re-run after a failed replay must complete")
	require.Equal(t, 1, calls)
	require.Equal(t, uint64(1000), result.LedgerSlot)
}

// TestSyncReplayReadsTheCertifiedImmutableDB pins that the replay is handed
// the ImmutableDB the bootstrap verified, ending at the certified tip.
func TestSyncReplayReadsTheCertifiedImmutableDB(t *testing.T) {
	t.Parallel()
	_, certifiedHash := validImmutableFiles(t, 1000)
	var immTip *ocommon.Point
	_, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state: preConwayLedgerState(t),
		replay: func(
			_ context.Context,
			db *database.Database,
			_ string,
			imm *immutable.ImmutableDb,
		) error {
			require.NotNil(t, imm, "the replay must get the verified database")
			tip, err := imm.GetTip()
			if err != nil {
				return err
			}
			immTip = tip
			return db.SetTip(ochainsync.Tip{
				Point:       ocommon.NewPoint(1000, certifiedHash),
				BlockNumber: 2,
			}, nil)
		},
	})
	require.NoError(t, err)
	require.NotNil(t, immTip)
	require.Equal(t, uint64(1000), immTip.Slot)
	require.Equal(t, certifiedHash, immTip.Hash)
}

func TestSyncReplayMustReachTheCertifiedTip(t *testing.T) {
	t.Parallel()
	var calls int
	var dirs []string
	cfg, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state:  preConwayLedgerState(t),
		replay: stubReplay(t, &calls, &dirs, 999),
	})
	require.ErrorContains(t, err, "certified ImmutableDB tip")
	db := openReplayedDB(t, cfg)
	status, err := db.GetChainState("sync_status", nil)
	require.NoError(t, err)
	require.Equal(t, syncStatusInProgress, status)
}

func TestSyncReplayMustReachTheCertifiedBlock(t *testing.T) {
	t.Parallel()
	otherHash := make([]byte, 32)
	otherHash[0] = 0x01
	cfg, _, err := syncOverRefusedState(t, replayFixtureOptions{
		state: preConwayLedgerState(t),
		replay: func(
			_ context.Context,
			db *database.Database,
			_ string,
			_ *immutable.ImmutableDb,
		) error {
			return db.SetTip(ochainsync.Tip{
				Point:       ocommon.NewPoint(1000, otherHash),
				BlockNumber: 2,
			}, nil)
		},
	})
	require.ErrorContains(t, err, "certified ImmutableDB tip",
		"a replayed tip at the certified slot on another block must fail")
	db := openReplayedDB(t, cfg)
	status, err := db.GetChainState("sync_status", nil)
	require.NoError(t, err)
	require.Equal(t, syncStatusInProgress, status)
}

func TestReplaysLedgerOnlyForAFreshBootstrapOfAPreConwayState(t *testing.T) {
	t.Parallel()
	replay := func(
		context.Context, *database.Database, string, *immutable.ImmutableDb,
	) error {
		return nil
	}
	preConway := fmt.Errorf(
		"selecting ledger state: %w", ledgerstate.ErrPreConwaySnapshotUnsupported,
	)
	preConwayPastTip := fmt.Errorf(
		"%w: %w: state slot 2000, ImmutableDB tip slot 1000",
		ledgerstate.ErrPreConwaySnapshotUnsupported, ErrLedgerStateTooRecent,
	)
	tests := []struct {
		name    string
		cfg     SyncConfig
		catchUp bool
		err     error
		want    bool
	}{
		{
			name: "fresh bootstrap of a pre-Conway state",
			cfg:  SyncConfig{ReplayLedger: replay},
			err:  preConway,
			want: true,
		},
		{
			name:    "catch-up",
			cfg:     SyncConfig{ReplayLedger: replay},
			catchUp: true,
			err:     preConway,
		},
		{
			name: "reward-state repair",
			cfg: SyncConfig{
				ReplayLedger:            replay,
				RepairLegacyRewardState: true,
			},
			err: preConway,
		},
		{
			name: "fresh bootstrap of a pre-Conway state past the tip",
			cfg:  SyncConfig{ReplayLedger: replay},
			err:  preConwayPastTip,
			want: true,
		},
		{
			name:    "catch-up over a pre-Conway state past the tip",
			cfg:     SyncConfig{ReplayLedger: replay},
			catchUp: true,
			err:     preConwayPastTip,
		},
		{
			name: "reward-state repair over a pre-Conway state past the tip",
			cfg: SyncConfig{
				ReplayLedger:            replay,
				RepairLegacyRewardState: true,
			},
			err: preConwayPastTip,
		},
		{
			name: "no replay configured",
			err:  preConway,
		},
		{
			name: "another import failure",
			cfg:  SyncConfig{ReplayLedger: replay},
			err:  errors.New("ancillary signature mismatch"),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, tc.cfg.replaysLedger(tc.catchUp, tc.err))
		})
	}
}

// A Babbage state whose genesis delegates are not the genesis file's cannot
// be imported, so the ledger is replayed instead of the sync failing.
func TestSyncReplaysLedgerWhenBabbageGenesisDelegatesDiffer(t *testing.T) {
	t.Parallel()
	_, certifiedHash := validImmutableFiles(t, 1000)
	var calls int
	var dirs []string
	_, result, err := syncOverRefusedState(t, replayFixtureOptions{
		state:     babbageLedgerState(t, 1000, certifiedHash, false),
		genDelegs: babbageGenesisDelegatesJSON(),
		replay:    stubReplay(t, &calls, &dirs, 1000),
	})
	require.NoError(t, err,
		"a state with re-delegated genesis keys must fall back to a replay")
	require.Equal(t, 1, calls)
	require.Equal(t, uint64(1000), result.LedgerSlot)
}

// A Babbage state with the genesis file's delegates, including none at all
// against a genesis with none, is imported, not replayed.
func TestSyncImportsBabbageStateWithMatchingGenesisDelegates(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		withGenDelegs bool
		genesis       map[string]any
	}{
		"none in both":          {false, nil},
		"the same delegate set": {true, babbageGenesisDelegatesJSON()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, certifiedHash := validImmutableFiles(t, 1000)
			var calls int
			var dirs []string
			_, result, err := syncOverRefusedState(t, replayFixtureOptions{
				state: babbageLedgerState(
					t, 1000, certifiedHash, tc.withGenDelegs,
				),
				genDelegs: tc.genesis,
				replay:    stubReplay(t, &calls, &dirs, 1000),
			})
			require.NoError(t, err)
			require.Zero(t, calls, "a matching state is imported")
			require.Equal(t, uint64(1000), result.LedgerSlot)
		})
	}
}

// A clean Babbage state packaged past the certified tip is replayed, as any
// pre-Conway state is, and not refused as too recent.
func TestSyncReplaysLedgerWhenCleanBabbageStateIsPastTheTip(t *testing.T) {
	t.Parallel()
	_, certifiedHash := validImmutableFiles(t, 1000)
	var calls int
	var dirs []string
	_, result, err := syncOverRefusedState(t, replayFixtureOptions{
		state:     babbageLedgerState(t, 1500, certifiedHash, false),
		stateSlot: 1500,
		replay:    stubReplay(t, &calls, &dirs, 1000),
	})
	require.NoError(t, err,
		"a clean pre-Conway state past the tip must fall back to a replay")
	require.Equal(t, 1, calls)
	require.Equal(t, uint64(1000), result.LedgerSlot)
}

// A fresh bootstrap of a Babbage state whose certificate state the import
// cannot read replays the ledger: the state is refused while preparing, before
// the sync chooses import, rather than by the import itself.
func TestSyncReplaysLedgerWhenBabbageCertStateIsUnreadable(t *testing.T) {
	t.Parallel()
	_, certifiedHash := validImmutableFiles(t, 1000)
	var calls int
	var dirs []string
	// The accounts UMap is an array, but its credential map is not a map.
	accounts := []any{uint64(5), map[uint64]uint64{}}
	_, result, err := syncOverRefusedState(t, replayFixtureOptions{
		state: babbageLedgerStateWith(
			t, 1000, certifiedHash, false, accounts,
		),
		replay: stubReplay(t, &calls, &dirs, 1000),
	})
	require.NoError(t, err,
		"an unreadable Babbage certificate state must fall back to a replay")
	require.Equal(t, 1, calls)
	require.Equal(t, uint64(1000), result.LedgerSlot)
}
