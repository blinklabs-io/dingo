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
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// ratificationWriteDB pauses the first transaction that clears the pending
// record. The ratification marks are staged by then and become durable only
// if the whole transaction commits.
type ratificationWriteDB struct {
	ledgerdb.LedgerDB
	started     chan struct{}
	result      chan error
	intercepted atomic.Bool
	finished    sync.Once
}

func (d *ratificationWriteDB) DeleteSyncState(key string, txn ledgerdb.Txn) error {
	if key == database.PendingRatificationSyncKey &&
		d.intercepted.CompareAndSwap(false, true) {
		close(d.started)
		if err := <-d.result; err != nil {
			return err
		}
	}
	return d.LedgerDB.DeleteSyncState(key, txn)
}

func (d *ratificationWriteDB) finish(err error) {
	d.finished.Do(func() { d.result <- err })
}

func holdRatificationWrite(t *testing.T, ls *LedgerState) *ratificationWriteDB {
	t.Helper()
	db := &ratificationWriteDB{
		LedgerDB: ls.ledgerDB(),
		started:  make(chan struct{}),
		result:   make(chan error, 1),
	}
	ls.ldb = db
	t.Cleanup(func() { db.finish(nil) })
	return db
}

func (d *ratificationWriteDB) wait(
	t *testing.T,
	ls *LedgerState,
	epoch uint64,
) *ratificationJob {
	t.Helper()
	select {
	case <-d.started:
	case <-time.After(10 * time.Second):
		t.Fatalf("ratification job for epoch %d never attempted to commit its decision", epoch)
	}
	record, err := loadPendingRatification(d, nil)
	require.NoError(t, err)
	require.NotNil(t, record, "the decision is already durable")
	require.Equal(t, epoch, record.Epoch)
	ls.ratificationMu.Lock()
	job := ls.ratificationJob
	ls.ratificationMu.Unlock()
	require.NotNil(t, job)
	require.Equal(t, record, &job.record)
	return job
}

// failAndWait fails the held write and returns once the job waits to try
// again, on a timer that never fires, so the record stays unwritten.
func (d *ratificationWriteDB) failAndWait(
	t *testing.T,
	ls *LedgerState,
) *heldRetryTimers {
	t.Helper()
	timers := &heldRetryTimers{armed: make(chan struct{}, 1)}
	ls.ratificationTimers = timers
	d.finish(errors.New("ratification write unavailable"))
	testutil.RequireReceive(t, timers.armed, testutil.AsyncWait,
		"the failed write was not scheduled for another try")
	// A hand-built ledger has no shutdown signal, so end the held retry
	// before the cleanup that closes the ledger waits for it.
	ls.ratificationMu.Lock()
	job := ls.ratificationJob
	ls.ratificationMu.Unlock()
	t.Cleanup(job.settle)
	return timers
}

func (s *govDiffScenario) proposalByMarker(
	t *testing.T,
	marker byte,
) *models.GovernanceProposal {
	t.Helper()
	p, err := seedDB(t, s.db).GetGovernanceProposal(
		context.Background(),
		repeatByte(32, marker),
		0,
		nil,
	)
	require.NoError(t, err)
	return p
}

// A job that has decided but not written by the next boundary must not lose
// the decision: that boundary writes it before ENACT reads it, and the job's
// own write then finds nothing to do.
func TestNextBoundaryWritesUndeliveredRatification(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	job := writer.wait(t, s.ls, 742)
	writer.failAndWait(t, s.ls)
	stored, err := loadPendingRatification(s.ls.ledgerDB(), nil)
	require.NoError(t, err)
	require.Equal(t, &job.record, stored)
	require.Nil(t, s.proposalByMarker(t, 0x71).RatifiedEpoch)

	s.run(t, 1, func(*LedgerState) {})
	update := s.proposalByMarker(t, 0x71)
	require.NotNil(t, update.EnactedEpoch,
		"the boundary after an undelivered decision did not enact it")
	require.Equal(t, uint64(743), *update.EnactedEpoch)
	require.Equal(t, uint64(74_200), *update.RatifiedSlot)

	s.ls.applyRatificationJob(t.Context(), job)
	require.NoError(t, s.ls.WaitEpochBoundaryJob(t.Context()))
	rec, err := loadPendingRatification(s.ls.ledgerDB(), nil)
	require.NoError(t, err)
	require.Nil(t, rec)
	require.Equal(t, uint64(743), *s.proposalByMarker(t, 0x71).EnactedEpoch)
}

// epochWriteObserver observes writer acquisition without doing I/O inside a
// synctest bubble. The governance scenario tests exercise the real write.
type epochWriteObserver struct {
	ledgerdb.LedgerDB
	writes chan struct{}
}

func (db epochWriteObserver) Begin(
	_ context.Context,
	readWrite bool,
) ledgerdb.Txn {
	if readWrite {
		db.writes <- struct{}{}
	}
	return nil
}

func (epochWriteObserver) Run(ledgerdb.Txn, func(ledgerdb.Txn) error) error {
	return nil
}

func TestDecidedRatificationWaitsForBoundaryWriter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		finish     func(release, settle, closeLedger, endJob func())
		wantWrites int
		retry      bool
	}{
		{
			name:       "boundary releases its writer",
			finish:     func(release, _, _, _ func()) { release() },
			wantWrites: 1,
		},
		{
			name:   "boundary applies the decision itself",
			finish: func(_, settle, _, _ func()) { settle() },
		},
		{
			name:   "ledger closes",
			finish: func(_, _, closeLedger, _ func()) { closeLedger() },
		},
		{
			name:   "job's context ends",
			finish: func(_, _, _, endJob func()) { endJob() },
		},
		{
			name:       "rollback retries a retained decision",
			finish:     func(release, _, _, _ func()) { release() },
			wantWrites: 1,
			retry:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db := epochWriteObserver{writes: make(chan struct{}, 1)}
				publishCtx, closeLedger := context.WithCancel(t.Context())
				defer closeLedger()
				job := &ratificationJob{
					record: pendingRatificationRecord{
						Epoch: 742, BoundarySlot: 74_200, ID: 1,
					},
					decided: make(chan struct{}),
					settled: make(chan struct{}),
				}
				close(job.decided)
				ls := newLedgerStateWithJob(db, publishCtx, job)
				if tc.retry {
					ls.rewardInputRollbackActive.Add(1)
					ls.applyRatificationJob(t.Context(), job)
					ls.rewardInputRollbackActive.Add(-1)
				}
				release := ls.beginRewardPrecomputeBoundary()
				defer release()

				ctx, endJob := context.WithCancel(t.Context())
				defer endJob()
				workerDone := make(chan struct{})
				go func() {
					defer close(workerDone)
					if tc.retry {
						ls.retryRatificationApply(t.Context())
						ls.ratificationWG.Wait()
						return
					}
					ls.applyRatificationJob(ctx, job)
				}()
				synctest.Wait()
				require.Empty(t, db.writes,
					"background ratification opened a writer during the boundary")
				select {
				case <-workerDone:
					t.Fatal("ratification stopped waiting before the boundary completed")
				default:
				}

				tc.finish(release, job.settle, closeLedger, endJob)
				synctest.Wait()
				select {
				case <-workerDone:
				default:
					t.Fatal("ratification writer did not finish")
				}
				require.Len(t, db.writes, tc.wantWrites)
			})
		})
	}
}

func TestDeferredRewardStakeInputWriterSkipsActiveBoundary(t *testing.T) {
	t.Parallel()
	db := epochWriteObserver{writes: make(chan struct{}, 1)}
	ls := &LedgerState{ldb: db}
	release := ls.beginRewardPrecomputeBoundary()
	defer release()

	require.NoError(t, ls.completePendingRewardStakeInputs(742))
	require.Empty(t, db.writes,
		"stake-input rebuild opened a writer during the boundary")

	release()
	require.NoError(t, ls.completePendingRewardStakeInputs(742))
	require.Len(t, db.writes, 1)
}

// Readers of the boundary's marks wait for them to be durable.
func TestWaitEpochBoundaryJobBlocksUntilDurable(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	writer.wait(t, s.ls, 742)

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(
		t, s.ls.WaitEpochBoundaryJob(cancelled), context.Canceled,
		"a reader went ahead before the decision was written",
	)

	writer.finish(nil)
	require.NoError(t, s.ls.WaitEpochBoundaryJob(t.Context()))
	require.NotNil(t, s.proposalByMarker(t, 0x71).RatifiedEpoch)
}

func queryProposals(
	t *testing.T,
	ls *LedgerState,
) olocalstatequery.ProposalsResult {
	t.Helper()
	// GetProposals answers for the epoch the consensus snapshot names.
	ls.publishSnapshotsLocked()
	result, err := ls.queryShelleyGetProposals(context.Background(), nil, QueryPoint{}, nil)
	require.NoError(t, err)
	wrapped, ok := result.([]any)
	require.True(t, ok)
	require.Len(t, wrapped, 1)
	proposals, ok := wrapped[0].(olocalstatequery.ProposalsResult)
	require.True(t, ok)
	return proposals
}

// LSQ GetProposals returns the Conway proposals set: an action RATIFY just
// classified expired, and its child, stay in it until the boundary that
// drops them.
func TestGetProposalsReturnsTheProposalsSet(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	s.run(t, 1, func(ls *LedgerState) {
		require.NoError(t, ls.WaitEpochBoundaryJob(t.Context()))
	})
	require.NotNil(t, s.proposalByMarker(t, 0x77).ExpiredEpoch)

	proposals := queryProposals(t, s.ls)
	require.Len(t, proposals, 5, "expired members missing from GetProposals")

	s.run(t, 1, func(ls *LedgerState) {
		require.NoError(t, ls.WaitEpochBoundaryJob(t.Context()))
	})
	proposals = queryProposals(t, s.ls)
	// The committee update was enacted; the lapsed action and its child
	// were dropped.
	require.Len(t, proposals, 2)
}

// A rollback below the pending boundary discards its decision; one that keeps
// the boundary keeps it.
func TestRollbackDiscardsRatificationOfRemovedBoundary(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		rollbackTo uint64
		keeps      bool
	}{
		{"below the boundary", 74_199, false},
		{"within the epoch", 74_200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newGovDiffScenario(t)
			writer := holdRatificationWrite(t, s.ls)
			// The tips the rollback returns to, on either side of the
			// boundary the record is journaled at.
			fxTip(t, s.ls, fxPoint(74_199))
			s.run(t, 1, func(*LedgerState) {})
			job := writer.wait(t, s.ls, 742)
			writer.failAndWait(t, s.ls)
			fxTip(t, s.ls, fxPoint(74_200))

			// The record goes with the set's rollback, so the rollback
			// transaction rolls the set back as a chain rollback does.
			txn := s.db.Transaction(context.Background(), true)
			require.NoError(t, txn.Do(func(txn *database.Txn) error {
				s.ls.stageUtxoSetRollback(txn, fxPoint(tc.rollbackTo))
				s.ls.discardPendingRatificationAfterSlot(txn, tc.rollbackTo)
				return nil
			}))
			require.False(t, s.ls.utxoSetFailed.Load())
			// Read before retrying, since the job's own write deletes
			// the record when it commits.
			after, err := loadPendingRatification(s.ls.ledgerDB(), nil)
			require.NoError(t, err)
			if tc.keeps {
				require.Equal(t, &job.record, after,
					"a rollback that keeps the boundary dropped its record")
				s.ls.retryRatificationApply(t.Context())
				require.NoError(
					t, s.ls.WaitEpochBoundaryJob(t.Context()),
				)
				require.NotNil(t, s.proposalByMarker(t, 0x71).RatifiedEpoch)
				return
			}
			require.Nil(t, after,
				"a rollback below the boundary kept its record")
			select {
			case <-job.settled:
			default:
				t.Fatal("rollback left readers waiting on a discarded decision")
			}
			s.ls.applyRatificationJob(t.Context(), job)
			require.NoError(t, s.ls.WaitEpochBoundaryJob(t.Context()))
			rec, err := loadPendingRatification(s.ls.ledgerDB(), nil)
			require.NoError(t, err)
			require.Nil(t, rec)
			require.Nil(t, s.proposalByMarker(t, 0x71).RatifiedEpoch,
				"a rolled-back boundary's decision was written")
		})
	}
}

func seedResumeBlocks(
	t *testing.T,
	db *database.Database,
	firstSlot uint64,
	count int,
) {
	t.Helper()
	txn := db.BlobTxn(true)
	var prev []byte
	for i := range count {
		hash := make([]byte, 32)
		binary.BigEndian.PutUint64(hash, uint64(i)+1)
		require.NoError(t, db.BlockCreate(models.Block{
			Slot:     firstSlot + uint64(i),
			Number:   uint64(i) + 1,
			Hash:     hash,
			PrevHash: prev,
			Cbor:     []byte{0x80},
		}, txn))
		prev = hash
	}
	require.NoError(t, txn.Commit())
}

// A restart with an undecided boundary records a rewind below it; one too far
// back for the rollback intent fails start-up instead.
func TestResumePendingRatificationRewindsOrFails(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		blocks int
		fails  bool
	}{
		{"within the intent limit", 4, false},
		{"beyond the intent limit", maxRollbackIntentBlocks + 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			const boundary = 1_000
			seedResumeBlocks(t, db, boundary-1, tc.blocks)
			// The record names a boundary the store's tip is past.
			require.NoError(t, db.SetTip(ochainsync.Tip{
				Point: ocommon.NewPoint(boundary+1, repeatByte(32, 0x0b)),
			}, nil))
			raw, err := json.Marshal(pendingRatificationRecord{
				Epoch: 10, BoundarySlot: boundary, ID: 1,
			})
			require.NoError(t, err)
			require.NoError(t, seedDB(t, db).SetSyncState(
				pendingRatificationSyncKey, string(raw), nil,
			))
			ls := &LedgerState{db: db, config: LedgerStateConfig{
				Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			}}
			fxAttachLedgerDB(t, ls)
			err = ls.resumePendingRatificationIntent(context.Background())
			if tc.fails {
				require.ErrorIs(t, err, errRollbackIntentTooLarge)
				require.ErrorContains(t, err, "resync required")
				return
			}
			require.NoError(t, err)
			point, blocks, pending, err := loadRollbackIntent(db)
			require.NoError(t, err)
			require.True(t, pending)
			require.Equal(t, uint64(boundary-1), point.Slot)
			require.Len(t, blocks, tc.blocks-1)
		})
	}
}

// The ledger rollback transaction discards a pending ratification whose
// boundary it removes, and keeps one it does not.
func TestLedgerRollbackDiscardsPendingRatification(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		above uint64
		keeps bool
	}{
		{"boundary above the rollback point", 1, false},
		{"boundary at the rollback point", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture := newChainsyncRollbackFixture(t)
			ls := fixture.ls
			rec := pendingRatificationRecord{
				Epoch:        1,
				BoundarySlot: fixture.ancestorTip.Point.Slot + tc.above,
				ID:           7,
			}
			raw, err := json.Marshal(rec)
			require.NoError(t, err)
			require.NoError(t, seedDB(t, ls.db).SetSyncState(
				pendingRatificationSyncKey, string(raw), nil,
			))
			job := &ratificationJob{
				record:  rec,
				decided: make(chan struct{}),
				settled: make(chan struct{}),
			}
			ls.ratificationMu.Lock()
			ls.ratificationJob = job
			ls.ratificationMu.Unlock()

			require.NoError(
				t,
				ls.rollback(context.Background(), fixture.ancestorTip.Point),
			)

			stored, err := loadPendingRatification(ls.ledgerDB(), nil)
			require.NoError(t, err)
			if tc.keeps {
				require.Equal(t, &rec, stored)
				return
			}
			require.Nil(t, stored, "rollback kept a removed boundary's record")
			select {
			case <-job.settled:
			default:
				t.Fatal("rollback left readers waiting on a discarded decision")
			}
		})
	}
}

// Ledger-state queries wait for the boundary job, so none answers from a
// state missing the boundary's mark snapshot or RATIFY marks.
func TestLedgerStateQueryWaitsForBoundaryJob(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	wireDeferredBoundarySnapshot(s.ls, s.snapshotMgr)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	writer.wait(t, s.ls, 742)

	answered := make(chan error, 1)
	go func() {
		_, err := s.ls.Query(t.Context(), &olocalstatequery.BlockQuery{}, QueryPoint{})
		answered <- err
	}()
	require.Never(t, func() bool { return len(answered) > 0 },
		300*time.Millisecond, 10*time.Millisecond,
		"a ledger-state query answered before the boundary job wrote")
	rows, err := seedDB(t, s.db).GetPoolStakeSnapshotsByEpoch(742, "mark", nil)
	require.NoError(t, err)
	require.Empty(t, rows, "the boundary wrote the mark snapshot itself")

	writer.finish(nil)
	select {
	case <-answered:
	case <-time.After(10 * time.Second):
		t.Fatal("query still waiting after the boundary job wrote")
	}
	rows, err = seedDB(t, s.db).GetPoolStakeSnapshotsByEpoch(742, "mark", nil)
	require.NoError(t, err)
	require.NotEmpty(t, rows)
}

type govDiffProposalDump struct {
	ID           string  `json:"id"`
	RatifiedAt   *uint64 `json:"ratified_slot"`
	RatifiedIn   *uint64 `json:"ratified_epoch"`
	EnactedAt    *uint64 `json:"enacted_slot"`
	EnactedIn    *uint64 `json:"enacted_epoch"`
	ExpiredAt    *uint64 `json:"expired_slot"`
	ExpiredIn    *uint64 `json:"expired_epoch"`
	DroppedAt    *uint64 `json:"dropped_slot"`
	DroppedIn    *uint64 `json:"dropped_epoch"`
	DeletedAfter *uint64 `json:"deleted_slot"`
}

type govDiffEpochDump struct {
	Epoch        uint64                `json:"epoch"`
	Treasury     uint64                `json:"treasury"`
	Reserves     uint64                `json:"reserves"`
	Rewards      map[string]uint64     `json:"rewards"`
	Proposals    []govDiffProposalDump `json:"proposals"`
	Committee    map[string]uint64     `json:"committee"`
	PParams      string                `json:"pparams"`
	Mark         map[string]uint64     `json:"mark"`
	MarkRows     []string              `json:"mark_rows"`
	Summary      string                `json:"summary"`
	StakeInputs  []string              `json:"stake_inputs"`
	DRepPower    uint64                `json:"drep_power"`
	DepositPower map[string]uint64     `json:"deposit_power"`
}

type govDiffScenario struct {
	ls          *LedgerState
	db          *database.Database
	epoch       models.Epoch
	pparams     lcommon.ProtocolParameters
	proposals   []*models.GovernanceProposal
	credentials [][]byte
	drep        []byte
	snapshotMgr *snapshot.Manager
	// returnAddr is the reward address deposits are returned to, and
	// hotCredential the authorized hot key of the seeded committee member.
	returnAddr    []byte
	hotCredential []byte
	coldCred      []byte
	payeeAddr     lcommon.Address
	// tb is the test that owns the scenario, set by the cycle harness.
	tb *testing.T
}

const govDiffEpochLength = 100

// newGovDiffScenario seeds a Conway ledger with a committee update, a
// parameter change and a treasury withdrawal that all pass their votes, plus
// an action about to expire with a child. The committee update is a delaying
// action, so the three ratify and enact across different boundaries.
func newGovDiffScenario(t *testing.T) *govDiffScenario {
	t.Helper()
	return newGovDiffScenarioWithOptions(t, govDiffScenarioOptions{})
}

// govDiffScenarioOptions varies the seeded ledger for tests that add their
// own governance actions: the default proposals would serialize against them
// (delaying actions enact one per boundary) and orphan competing roots.
type govDiffScenarioOptions struct {
	noProposals bool
	// beforeMigration writes to the metadata store what a v0.94.2 node left
	// in it, before the LedgerDB set opens and takes it over as an upgraded
	// node's first start does.
	beforeMigration func(*database.Database)
}

func newGovDiffScenarioWithOptions(
	t *testing.T,
	opts govDiffScenarioOptions,
) *govDiffScenario {
	t.Helper()
	dbCfg := &database.Config{DataDir: t.TempDir()}
	if opts.beforeMigration != nil {
		// Only the v0.94.2 migration source keeps SQL ledger state.
		dbCfg.Role = database.RoleReleased
	}
	db, err := dbtest.NewDatabase(t, dbCfg)
	require.NoError(t, err)
	closing := db
	t.Cleanup(func() {
		target := closing
		closing = nil
		require.NoError(t, dbtest.CloseDatabase(target))
	})
	if opts.beforeMigration != nil {
		opts.beforeMigration(db)
	}
	// Everything below is seeded into the database's LedgerDB set.
	OpenLiveSetForTest(t, db)

	const startEpoch = 741
	epoch := newTestEpoch(
		startEpoch, startEpoch*govDiffEpochLength, govDiffEpochLength,
		eras.ConwayEraDesc.Id,
	)
	require.NoError(t, seedDB(t, db).SetEpoch(
		epoch.StartSlot, epoch.EpochId, epoch.Nonce, epoch.EvolvingNonce,
		epoch.CandidateNonce, epoch.LastEpochBlockNonce, epoch.EraId,
		epoch.SlotLength, epoch.LengthInSlots, nil,
	))
	require.NoError(t, seedDB(t, db).SetNetworkState(
		1_000_000, 10_000_000, epoch.StartSlot, nil,
	))
	pparams := donationTestConwayPParams(10)
	pparams.MinCommitteeSize = 1
	pparams.CommitteeTermLimit = 100
	pparams.NOpt = 500
	pparams.A0 = &cbor.Rat{Rat: big.NewRat(3, 10)}
	pparams.Rho = &cbor.Rat{Rat: big.NewRat(3, 1000)}
	pparams.Tau = &cbor.Rat{Rat: big.NewRat(2, 10)}

	seedLiveDelegatedStake(t, db, hfrLiveYesPool, 6_283)
	seedLiveDelegatedStake(t, db, hfrLiveSilentPool, 3_717)

	s := &govDiffScenario{db: db, epoch: epoch, pparams: pparams}
	s.seedRetiringPool(t, startEpoch+1)
	require.NoError(t, seedDB(t, db).AddNetworkDonation(
		epoch.StartSlot+5, startEpoch, 5_000, nil,
	))
	account := func(
		marker byte,
		drep []byte,
		pool string,
		utxo uint64,
	) []byte {
		cred := repeatByte(28, marker)
		var poolKey []byte
		if pool != "" {
			poolKey = []byte(pool)
		}
		require.NoError(
			t,
			seedCreateAccount(t, db, context.Background(), nil, &models.Account{
				StakingKey: cred,
				Drep:       drep,
				Pool:       poolKey,
				AddedSlot:  epoch.StartSlot,
				Active:     true,
				Reward:     types.Uint64(0),
			}),
		)
		if utxo > 0 {
			seedTestStakedOutput(
				t, seedLedgerOf(t, db), repeatByte(32, marker), 0, cred, utxo,
			)
		}
		s.credentials = append(s.credentials, cred)
		return cred
	}
	rewardAddress := func(cred []byte) (lcommon.Address, []byte) {
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet,
			nil, cred,
		)
		require.NoError(t, err)
		raw, err := addr.Bytes()
		require.NoError(t, err)
		return addr, raw
	}

	s.drep = repeatByte(28, 0xe1)
	require.NoError(t, seedCreateDrep(t, db, context.Background(), nil, &models.Drep{
		Credential:  s.drep,
		AddedSlot:   epoch.StartSlot,
		ExpiryEpoch: startEpoch + 100,
		Active:      true,
	}))
	// Every post-SNAP credit below lands on an account delegated to a pool,
	// so a mark snapshot read after the boundary without excluding them
	// differs from the SNAP point.
	account(0xe2, s.drep, "", 50_000)
	returnCred := account(0xe3, s.drep, hfrLiveYesPool, 0)
	_, returnAddr := rewardAddress(returnCred)
	payee := account(0xe4, nil, hfrLiveSilentPool, 0)
	payeeAddr, _ := rewardAddress(payee)

	coldCredential := repeatByte(28, 0xd1)
	hotCredential := repeatByte(28, 0xd2)
	require.NoError(
		t,
		seedDB(t, db).SetCommitteeMembers(context.Background(), []*models.CommitteeMember{{
			ColdCredHash: coldCredential,
			ExpiresEpoch: startEpoch + 100,
			AddedSlot:    1,
		}}, nil),
	)
	require.NoError(
		t,
		seedDB(t, db).SetCommitteeQuorum(context.Background(), big.NewRat(1, 1), 1, nil),
	)
	fxSeed(t, db, LedgerChanges{Committee: []CommitteeChange{{
		Slot: 1,
		Auth: &models.AuthCommitteeHot{
			ColdCredential: coldCredential,
			HotCredential:  hotCredential,
			CertificateID:  1,
			AddedSlot:      1,
		},
	}}})

	newMember := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.NewBlake2b224(repeatByte(28, 0xd3)),
	}
	committeeUpdate, err := lcommon.NewUpdateCommitteeGovAction(
		nil, nil,
		map[*lcommon.Credential]uint64{&newMember: startEpoch + 50},
		cbor.Rat{Rat: big.NewRat(1, 1)},
	)
	require.NoError(t, err)
	minFeeA := uint(77)
	parameterChange := &conway.ConwayParameterChangeGovAction{
		Type: uint(lcommon.GovActionTypeParameterChange),
		ParamUpdate: conway.ConwayProtocolParameterUpdate{
			MinFeeA: &minFeeA,
		},
	}
	withdrawal := &lcommon.TreasuryWithdrawalGovAction{
		Type:        uint(lcommon.GovActionTypeTreasuryWithdrawal),
		Withdrawals: map[*lcommon.Address]uint64{&payeeAddr: 1_000},
	}
	expiringFee := uint(55)
	expiring := &conway.ConwayParameterChangeGovAction{
		Type: uint(lcommon.GovActionTypeParameterChange),
		ParamUpdate: conway.ConwayProtocolParameterUpdate{
			MinFeeA: &expiringFee,
		},
	}
	s.returnAddr = returnAddr
	s.hotCredential = hotCredential
	s.coldCred = coldCredential
	s.payeeAddr = payeeAddr
	if !opts.noProposals {
		addProposal := func(
			marker byte,
			actionType lcommon.GovActionType,
			action any,
			expires uint64,
			parent *models.GovernanceProposal,
		) *models.GovernanceProposal {
			return s.addProposal(
				t, marker, actionType, action, startEpoch-1, expires, parent,
				epoch.StartSlot-10+uint64(len(s.proposals)),
			)
		}
		vote := func(
			p *models.GovernanceProposal,
			voterType uint8,
			credential []byte,
		) {
			s.castVote(
				t, p, voterType, credential, models.VoteYes, epoch.StartSlot-5,
			)
		}
		update := addProposal(0x71, lcommon.GovActionTypeUpdateCommittee,
			committeeUpdate, startEpoch+10, nil)
		vote(update, models.VoterTypeDRep, s.drep)
		vote(update, models.VoterTypeSPO, []byte(hfrLiveYesPool))
		change := addProposal(0x73, lcommon.GovActionTypeParameterChange,
			parameterChange, startEpoch+10, nil)
		vote(change, models.VoterTypeCC, hotCredential)
		vote(change, models.VoterTypeDRep, s.drep)
		vote(change, models.VoterTypeSPO, []byte(hfrLiveYesPool))
		payout := addProposal(0x75, lcommon.GovActionTypeTreasuryWithdrawal,
			withdrawal, startEpoch+10, nil)
		vote(payout, models.VoterTypeCC, hotCredential)
		vote(payout, models.VoterTypeDRep, s.drep)
		lapsing := addProposal(0x77, lcommon.GovActionTypeParameterChange,
			expiring, startEpoch, nil)
		addProposal(0x79, lcommon.GovActionTypeParameterChange,
			expiring, startEpoch+10, lapsing)
	}

	cfg := epochBoundaryBenchNodeConfig(t)
	s.ls = &LedgerState{
		db:             db,
		currentEra:     eras.ConwayEraDesc,
		currentEpoch:   epoch,
		currentPParams: pparams,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	seedEmptyRewardBasisForRollover(t, db, epoch, pparams)
	fxAttachLedgerDB(t, s.ls)
	s.snapshotMgr = snapshot.NewManager(
		s.ls.LedgerDB(),
		newTestEventBus(t, nil),
		nil,
	)
	s.wireSnapshotHooks()
	return s
}

// wireSnapshotHooks connects the scenario's ledger to the production snapshot
// manager the way the node wires its epoch-boundary hooks.
func (s *govDiffScenario) wireSnapshotHooks() {
	snapshotMgr := s.snapshotMgr
	// Production reads the SNAP-point stake inside the boundary.
	s.ls.SetEpochBoundarySnapshotStakeHook(
		func(txn ledgerdb.Txn, evt event.EpochTransitionEvent) error {
			return snapshotMgr.ComputeEpochBoundarySnapshot(
				context.Background(), txn, evt,
			)
		},
	)
	s.ls.SetEpochBoundarySnapshotHook(
		func(txn ledgerdb.Txn, evt event.EpochTransitionEvent) error {
			return snapshotMgr.CaptureEpochBoundarySnapshot(
				context.Background(), txn, evt,
			)
		},
	)
	s.ls.SetCurrentBoundarySPOStakeHook(
		func(
			txn ledgerdb.Txn,
			evt event.EpochTransitionEvent,
			incomingEraID uint,
		) ([]*models.PoolStakeSnapshot, error) {
			return snapshotMgr.CurrentBoundarySPOStakeRows(
				context.Background(), txn, evt, incomingEraID,
			)
		},
	)
}

// addProposal stores a governance proposal returning to the scenario's return
// address and tracks it for the per-epoch dumps.
func (s *govDiffScenario) addProposal(
	t *testing.T,
	marker byte,
	actionType lcommon.GovActionType,
	action any,
	proposedEpoch uint64,
	expires uint64,
	parent *models.GovernanceProposal,
	addedSlot uint64,
) *models.GovernanceProposal {
	t.Helper()
	encoded, err := cbor.Encode(action)
	require.NoError(t, err)
	proposal := &models.GovernanceProposal{
		TxHash:        repeatByte(32, marker),
		ActionType:    uint8(actionType),
		ProposedEpoch: proposedEpoch,
		ExpiresEpoch:  expires,
		AnchorURL:     "https://example.invalid/diff",
		AnchorHash:    repeatByte(32, marker+1),
		Deposit:       100,
		ReturnAddress: s.returnAddr,
		GovActionCbor: encoded,
		AddedSlot:     addedSlot,
	}
	if parent != nil {
		idx := parent.ActionIndex
		proposal.ParentTxHash = parent.TxHash
		proposal.ParentActionIdx = &idx
	}
	require.NoError(
		t,
		seedDB(t, s.db).SetGovernanceProposal(context.Background(), proposal, nil),
	)
	loaded, err := seedDB(t, s.db).GetGovernanceProposal(
		context.Background(),
		proposal.TxHash,
		0,
		nil,
	)
	require.NoError(t, err)
	s.proposals = append(s.proposals, loaded)
	return loaded
}

func (s *govDiffScenario) castVote(
	t *testing.T,
	p *models.GovernanceProposal,
	voterType uint8,
	credential []byte,
	vote uint8,
	slot uint64,
) {
	t.Helper()
	require.NoError(
		t,
		seedDB(t, s.db).SetGovernanceVote(context.Background(), &models.GovernanceVote{
			ProposalID:      p.ID,
			VoterType:       voterType,
			VoterCredential: credential,
			Vote:            vote,
			AddedSlot:       slot,
		}, nil),
	)
}

// run rolls the scenario over boundaries boundaries, calling settle after
// each commit, and dumps the ledger state after each.
func (s *govDiffScenario) run(
	t *testing.T,
	boundaries int,
	settle func(*LedgerState),
) []govDiffEpochDump {
	t.Helper()
	dumps := make([]govDiffEpochDump, 0, boundaries)
	for range boundaries {
		epoch, pparams := s.rollover(t, s.epoch, s.pparams, settle)
		s.epoch, s.pparams = epoch, pparams
		s.ls.currentEpoch = epoch
		s.ls.currentPParams = pparams
		dumps = append(dumps, s.dump(t, epoch.EpochId, pparams))
	}
	return dumps
}

// rollover commits one epoch rollover from the given ledger state and returns
// the epoch and parameters it produced. It leaves the scenario's own cursor
// alone so a caller can roll the same boundary over again after a rollback.
func (s *govDiffScenario) rollover(
	t *testing.T,
	epoch models.Epoch,
	pparams lcommon.ProtocolParameters,
	settle func(*LedgerState),
) (models.Epoch, lcommon.ProtocolParameters) {
	t.Helper()
	s.prepareRollover(t, epoch, pparams)
	return s.commitRollover(t, epoch, pparams, settle)
}

// commitRollover is rollover without the preparation, for a caller that
// applies one boundary more than once.
func (s *govDiffScenario) commitRollover(
	t *testing.T,
	epoch models.Epoch,
	pparams lcommon.ProtocolParameters,
	settle func(*LedgerState),
) (models.Epoch, lcommon.ProtocolParameters) {
	t.Helper()
	var result *EpochRolloverResult
	txn := s.db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		var err error
		result, err = s.ls.processEpochRollover(context.Background(),
			txn, epoch, eras.ConwayEraDesc, pparams,
		)
		return err
	}))
	require.NotNil(t, result)
	settle(s.ls)
	return result.NewCurrentEpoch, result.NewCurrentPParams
}

// prepareRollover writes the rows a real node has already stored by the time
// an epoch ends. Call it once per boundary.
func (s *govDiffScenario) prepareRollover(
	t *testing.T,
	epoch models.Epoch,
	pparams lcommon.ProtocolParameters,
) {
	t.Helper()
	seedEmptyRewardBasisForRollover(t, s.db, epoch, pparams)
	// The reward application reads the performance epoch's parameters
	// from the table a real node writes every boundary.
	stored, err := seedDB(t, s.db).GetPParams(
		epoch.EpochId, eras.ConwayEraDesc.Id,
		eras.ConwayEraDesc.DecodePParamsFunc, nil,
	)
	require.NoError(t, err)
	if stored == nil {
		encoded, err := cbor.Encode(&pparams)
		require.NoError(t, err)
		require.NoError(t, seedDB(t, s.db).SetPParams(
			encoded, epoch.StartSlot, epoch.EpochId,
			eras.ConwayEraDesc.Id, nil,
		))
	}
}

func (s *govDiffScenario) dump(
	t *testing.T,
	epoch uint64,
	pparams lcommon.ProtocolParameters,
) govDiffEpochDump {
	t.Helper()
	treasury, reserves, _ := fxNetworkState(t, s.db)
	d := govDiffEpochDump{
		Epoch:     epoch,
		Treasury:  treasury,
		Reserves:  reserves,
		Rewards:   map[string]uint64{},
		Committee: map[string]uint64{},
		Mark:      map[string]uint64{},
	}
	for _, cred := range s.credentials {
		account, err := seedDB(t, s.db).GetAccountByCredential(
			context.Background(),
			0,
			cred,
			true,
			nil,
		)
		require.NoError(t, err)
		require.NotNil(t, account)
		d.Rewards[hex.EncodeToString(cred[:4])] = uint64(account.Reward)
	}
	for _, p := range s.proposals {
		loaded, err := seedDB(t, s.db).GetGovernanceProposal(
			context.Background(),
			p.TxHash,
			p.ActionIndex,
			nil,
		)
		require.NoError(t, err)
		d.Proposals = append(d.Proposals, govDiffProposalDump{
			ID:           hex.EncodeToString(p.TxHash[:2]),
			RatifiedAt:   loaded.RatifiedSlot,
			RatifiedIn:   loaded.RatifiedEpoch,
			EnactedAt:    loaded.EnactedSlot,
			EnactedIn:    loaded.EnactedEpoch,
			ExpiredAt:    loaded.ExpiredSlot,
			ExpiredIn:    loaded.ExpiredEpoch,
			DroppedAt:    loaded.DroppedSlot,
			DroppedIn:    loaded.DroppedEpoch,
			DeletedAfter: loaded.DeletedSlot,
		})
	}
	members, err := seedDB(t, s.db).GetCommitteeMembers(context.Background(), nil)
	require.NoError(t, err)
	for _, m := range members {
		d.Committee[hex.EncodeToString(m.ColdCredHash[:4])] = m.ExpiresEpoch
	}
	encoded, err := cbor.Encode(pparams)
	require.NoError(t, err)
	d.PParams = hex.EncodeToString(encoded)
	rows, err := seedDB(t, s.db).GetPoolStakeSnapshotsByEpoch(epoch, "mark", nil)
	require.NoError(t, err)
	for _, row := range rows {
		d.Mark[hex.EncodeToString(row.PoolKeyHash)] = uint64(row.TotalStake)
	}
	for _, row := range rows {
		d.MarkRows = append(d.MarkRows, fmt.Sprintf(
			"%x stake=%d delegators=%d slot=%d autovote=%d/%t version=%d",
			row.PoolKeyHash, row.TotalStake, row.DelegatorCount,
			row.CapturedSlot, row.RewardAccountAutoVote,
			row.RewardAccountAutoVoteResolved, row.CalculationVersion,
		))
	}
	sort.Strings(d.MarkRows)
	summary, err := seedDB(t, s.db).GetEpochSummary(epoch, nil)
	require.NoError(t, err)
	if summary != nil {
		d.Summary = fmt.Sprintf(
			"active=%d pools=%d delegators=%d boundary=%d nonce=%x ready=%t",
			summary.TotalActiveStake, summary.TotalPoolCount,
			summary.TotalDelegators, summary.BoundarySlot, summary.EpochNonce,
			summary.SnapshotReady,
		)
	}
	d.StakeInputs = s.stakeInputRows(t, epoch)
	d.DRepPower, err = seedDB(t, s.db).GetDRepVotingPower(
		context.Background(),
		0,
		s.drep,
		0,
		nil,
	)
	require.NoError(t, err)
	deposits, _, err := governance.ActiveProposalDepositDRepPower(
		context.Background(),
		seedDB(t, s.db),
		nil,
		epoch,
		0,
	)
	require.NoError(t, err)
	if deposits != nil {
		// Deposit-power keys contain binary credential tags and digests.
		// Encode them before JSON serialization so the bytes survive it.
		d.DepositPower = make(map[string]uint64, len(deposits))
		for key, power := range deposits {
			d.DepositPower[hex.EncodeToString([]byte(key))] = power
		}
	}
	return d
}

// seedRetiringPool registers a pool whose retirement takes effect at
// retireEpoch, with one delegator and a deposit refundable to a registered
// reward account.
func (s *govDiffScenario) seedRetiringPool(t *testing.T, retireEpoch uint64) {
	t.Helper()
	pool := repeatByte(28, 0xb1)
	owner := repeatByte(28, 0xb2)
	delegator := repeatByte(28, 0xb3)
	reg := &models.PoolRegistration{
		PoolKeyHash:   pool,
		AddedSlot:     s.epoch.StartSlot,
		Pledge:        1_000_000,
		Cost:          340_000_000,
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		VrfKeyHash:    make([]byte, 32),
		RewardAccount: owner,
		DepositAmount: types.Uint64(500),
	}
	require.NoError(t, fxImportPool(t, s.db, context.Background(), nil, &models.Pool{
		PoolKeyHash:   pool,
		VrfKeyHash:    make([]byte, 32),
		Pledge:        1_000_000,
		Cost:          340_000_000,
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		RewardAccount: owner,
	}, reg))
	for _, account := range []*models.Account{
		{StakingKey: owner, Pool: []byte(hfrLiveYesPool)},
		{StakingKey: delegator, Pool: pool},
	} {
		account.AddedSlot = s.epoch.StartSlot
		account.Active = true
		require.NoError(
			t,
			seedCreateAccount(t, s.db, context.Background(), nil, account),
		)
		s.credentials = append(s.credentials, account.StakingKey)
	}
	seedTestStakedOutput(
		t, seedLedgerOf(t, s.db), repeatByte(32, 0xb4), 0, delegator, 2_222,
	)
	retireSlot := s.epoch.StartSlot + 1
	deposit := uint64(500)
	fxSeed(t, s.db, LedgerChanges{
		Pools: []PoolChange{{
			Slot: retireSlot,
			State: PoolState{
				Pool:          pool,
				Params:        CleanPoolRegistration(reg),
				RetiringEpoch: &retireEpoch,
				DepositHeld:   &deposit,
			},
		}},
		PoolEvents: []PoolEventChange{{
			Pool:  pool,
			Event: PoolEvent{Slot: retireSlot, RetiringEpoch: retireEpoch},
		}},
	})
}

func (s *govDiffScenario) stakeInputRows(
	t *testing.T,
	epoch uint64,
) []string {
	t.Helper()
	rows, err := seedDB(t, s.db).GetRewardStakeInputs(epoch, nil)
	require.NoError(t, err)
	ret := make([]string, 0, len(rows))
	for _, r := range rows {
		ret = append(ret, fmt.Sprintf(
			"%X/%d/%X=%d owner=%t registered=%t captured=%d boundary=%d",
			r.PoolKeyHash, r.CredentialTag, r.StakingKey, uint64(r.Stake),
			r.Owner, r.Registered, r.CapturedSlot, r.BoundarySlot,
		))
	}
	// The digest orders rows by pool, credential tag and key; their hex
	// forms have one length each, so sorting the rendered rows does that.
	sort.Strings(ret)
	return ret
}

// Deferring RATIFY must reproduce the committed in-transaction outcomes:
// the fixture records the four-boundary result with RATIFY run inside each
// boundary transaction. The two live paths still differ in SNAP timing.
func TestDeferredRatificationMatchesBoundaryRatification(t *testing.T) {
	t.Parallel()
	const boundaries = 4
	reference, err := os.ReadFile("testdata/governance_boundary_inline.json")
	require.NoError(t, err)
	var want []govDiffEpochDump
	require.NoError(t, json.Unmarshal(reference, &want))
	require.Len(t, want, boundaries)

	for _, deferSnapshot := range []bool{false, true} {
		name := "snapshot at boundary"
		if deferSnapshot {
			name = "snapshot deferred"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newGovDiffScenario(t)
			if deferSnapshot {
				wireDeferredBoundarySnapshot(s.ls, s.snapshotMgr)
			}
			writer := holdRatificationWrite(t, s.ls)
			first := true
			got := s.run(t, boundaries, func(ls *LedgerState) {
				if first {
					job := writer.wait(t, ls, 742)
					require.Equal(t, deferSnapshot, job.record.Snapshot)
					writer.finish(nil)
					first = false
				}
				require.NoError(t, ls.WaitEpochBoundaryJob(t.Context()))
			})
			for i := range want {
				require.Equal(t, want[i], got[i], "boundary %d", want[i].Epoch)
			}

			// The scenario must reach every outcome it compares.
			last := got[len(got)-1]
			enacted := 0
			for _, p := range last.Proposals {
				if p.EnactedIn != nil {
					enacted++
				}
			}
			require.Equal(t, 3, enacted, "committee, parameter and treasury actions")
			require.Len(t, last.Committee, 2)
			require.NotEqual(t, got[0].PParams, last.PParams)
			require.NotEqual(t, got[0].Treasury, last.Treasury)
			require.NotZero(t, last.DRepPower)
			require.NotEmpty(t, last.Mark)
			if out := os.Getenv("DINGO_GOV_DIFF_OUT"); deferSnapshot && out != "" {
				raw, err := json.MarshalIndent(got, "", "  ")
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(out, raw, 0o600))
			}
		})
	}
}

type writeOnlySnapshot struct{}

func (writeOnlySnapshot) SPOStakeRows() []*models.PoolStakeSnapshot { return nil }

func (writeOnlySnapshot) Write(ledgerdb.Txn) error { return nil }

// TestConsumePendingRatificationValidationOnlyKeepsStagedStakeInputs pins that
// a validation tick consuming a pending decision does not take the staged
// reward stake inputs, which belong to the real boundary's transaction.
func TestConsumePendingRatificationValidationOnlyKeepsStagedStakeInputs(
	t *testing.T,
) {
	t.Parallel()

	for _, validationOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("validationOnly=%t", validationOnly), func(t *testing.T) {
			t.Parallel()
			fixture := newChainsyncRollbackFixture(t)
			ls := fixture.ls
			rec := pendingRatificationRecord{Epoch: 1, BoundarySlot: 100, ID: 7}
			raw, err := json.Marshal(rec)
			require.NoError(t, err)
			require.NoError(t, seedDB(t, ls.db).SetSyncState(
				pendingRatificationSyncKey, string(raw), nil,
			))
			job := &ratificationJob{
				record:   rec,
				decided:  make(chan struct{}),
				settled:  make(chan struct{}),
				snapshot: writeOnlySnapshot{},
			}
			close(job.decided)
			ls.ratificationMu.Lock()
			ls.ratificationJob = job
			ls.ratificationMu.Unlock()
			var taken int
			ls.SetEpochBoundaryDeferredStakeInputsHook(
				func(ledgerdb.Txn) (func(ledgerdb.Txn) error, bool) {
					taken++
					return nil, false
				},
			)

			errRollBack := errors.New("roll back")
			txn := ls.db.Transaction(t.Context(), true)
			require.ErrorIs(t, txn.Do(func(txn *database.Txn) error {
				require.NoError(t, ls.consumePendingRatificationWithOptions(
					t.Context(), txn, validationOnly,
				))
				return errRollBack
			}), errRollBack)

			if validationOnly {
				require.Zero(t, taken,
					"the validation tick took the staged stake inputs")
			} else {
				require.Equal(t, 1, taken,
					"a real boundary must take the staged stake inputs")
			}
		})
	}
}
