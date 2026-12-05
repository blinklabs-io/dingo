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

package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

var errInjectedBackup = errors.New("injected backup failure")

// backupHooks replaces the blob, live UTxO set and metadata backup calls. A
// nil hook runs the real backup.
type backupHooks struct {
	blob     func(ctx context.Context, w io.Writer) error
	set      func(ctx context.Context, w io.Writer) error
	metadata func(ctx context.Context, dstPath string) error
	// stateRead runs once, on the snapshot's read of the ledger's state.
	stateRead     func() error
	stateReadOnce sync.Once
}

type hookedBlobStore struct {
	blob.BlobStore
	hooks *backupHooks
}

func (s hookedBlobStore) Backup(ctx context.Context, w io.Writer) error {
	if s.hooks.blob != nil {
		return s.hooks.blob(ctx, w)
	}
	return s.BlobStore.(blob.Backuper).Backup(ctx, w)
}

// Get is where the ledger's database reads its tip, the snapshot's state
// read. The hook is armed after setup, so its first call is that read. A
// blocked hook holds the read; its error is the snapshot's to observe
// through the deadline, so it is dropped here.
func (s hookedBlobStore) Get(txn types.Txn, key []byte) ([]byte, error) {
	if s.hooks.stateRead != nil {
		s.hooks.stateReadOnce.Do(func() { _ = s.hooks.stateRead() })
	}
	return s.BlobStore.Get(txn, key)
}

type hookedSet struct {
	store *badgerutxo.Store
	hooks *backupHooks
}

func (s hookedSet) Backup(ctx context.Context, w io.Writer) error {
	if s.hooks.set != nil {
		return s.hooks.set(ctx, w)
	}
	return s.store.Backup(ctx, w)
}

type hookedMetadataStore struct {
	metadata.MetadataStore
	hooks *backupHooks
}

func (s hookedMetadataStore) BackupTo(ctx context.Context, dst string) error {
	if s.hooks.metadata != nil {
		return s.hooks.metadata(ctx, dst)
	}
	return s.MetadataStore.(metadata.Backuper).BackupTo(ctx, dst)
}

// hookedSets holds the live UTxO set newHookedDB opened beside each
// database, which snapshotAt includes in the snapshot.
var hookedSets sync.Map

// newHookedDB opens a ledger database and the live UTxO set its snapshots
// carry, with their backups replaced by hooks.
func newHookedDB(
	t *testing.T,
	reg prometheus.Registerer,
	hooks *backupHooks,
) *database.Database {
	t.Helper()
	db, err := dbtest.NewDatabaseWithOptions(t, dbtest.Options{
		Config: &database.Config{DataDir: t.TempDir(), PromRegistry: reg},
	})
	require.NoError(t, err)
	hookBlobStore(db, hooks)
	store := openUtxoSetStore(t, t.TempDir())
	applyBlocks(t, store, 1, 1)
	hookedSets.Store(db, hookedSet{store: store, hooks: hooks})
	t.Cleanup(func() { hookedSets.Delete(db) })
	return db
}

// newHookedReleasedDB opens a v0.94.2 database, whose snapshot carries its
// metadata store beside the blob store, with their backups replaced by
// hooks.
func newHookedReleasedDB(
	t *testing.T,
	reg prometheus.Registerer,
	hooks *backupHooks,
) *database.Database {
	t.Helper()
	db, err := dbtest.NewDatabaseWithMetadataWrapper(
		t,
		dbtest.Options{Config: &database.Config{
			DataDir:      t.TempDir(),
			PromRegistry: reg,
			Role:         database.RoleReleased,
		}},
		func(m metadata.MetadataStore) metadata.MetadataStore {
			return hookedMetadataStore{MetadataStore: m, hooks: hooks}
		},
	)
	require.NoError(t, err)
	hookBlobStore(db, hooks)
	return db
}

func hookBlobStore(db *database.Database, hooks *backupHooks) {
	_, release := db.SetBlobStore(
		hookedBlobStore{BlobStore: db.Blob(), hooks: hooks},
	)
	release()
}

func snapshotAt(
	ctx context.Context,
	db *database.Database,
	dir string,
	opts ...lifecycle.ManifestOption,
) (lifecycle.Manifest, error) {
	if set, ok := hookedSets.Load(db); ok {
		opts = append(opts, lifecycle.WithUtxoSetBackup(set.(hookedSet)))
	}
	return lifecycle.Snapshot(
		ctx, db, dir, lifecycle.TriggerManual, "test-version",
		"badger", "sqlite", opts...,
	)
}

// requireBarrierReleased fails unless a read-write transaction can start,
// which it cannot while a Snapshot still holds the commit barrier.
func requireBarrierReleased(t *testing.T, db *database.Database) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resume, err := db.PauseCommitsContext(ctx)
	require.NoError(t, err, "commit barrier still held")
	resume()
}

func gatherFamily(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
) *dto.MetricFamily {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() == name {
			return f
		}
	}
	return nil
}

func metricLabel(mt *dto.Metric, name string) string {
	for _, label := range mt.GetLabel() {
		if label.GetName() == name {
			return label.GetValue()
		}
	}
	return ""
}

func TestSnapshotMaxCommitPauseAbortsAndReleasesBarrier(t *testing.T) {
	t.Parallel()

	hooks := &backupHooks{
		blob: func(ctx context.Context, _ io.Writer) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	db := newHookedDB(t, nil, hooks)
	dir := snapshotTestDir(t, "snap")

	// The outer deadline only keeps a regression from hanging the run.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := snapshotAt(
		ctx, db, dir,
		lifecycle.WithMaxCommitPause(50*time.Millisecond),
	)
	require.ErrorIs(t, err, lifecycle.ErrCommitPauseExceeded)
	require.NoDirExists(t, dir)
	requireBarrierReleased(t, db)
}

func TestSnapshotMaxCommitPauseReleasesBarrierBeforeBackupStops(t *testing.T) {
	t.Parallel()

	backupStarted := make(chan struct{})
	backupStopped := make(chan struct{})
	finishBackup := make(chan struct{})
	releaseBackup := sync.OnceFunc(func() { close(finishBackup) })
	defer releaseBackup()
	hooks := &backupHooks{
		blob: func(_ context.Context, w io.Writer) error {
			defer close(backupStopped)
			close(backupStarted)
			<-finishBackup
			_, err := io.WriteString(w, "blob")
			return err
		},
		set: func(_ context.Context, w io.Writer) error {
			_, err := io.WriteString(w, "set")
			return err
		},
	}
	db := newHookedDB(t, nil, hooks)
	dir := snapshotTestDir(t, "snap")
	finished := make(chan error, 1)
	go func() {
		_, err := snapshotAt(
			t.Context(), db, dir,
			lifecycle.WithMaxCommitPause(time.Second),
		)
		finished <- err
	}()

	select {
	case <-backupStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("blob backup did not start")
	}
	requireBarrierReleased(t, db)
	select {
	case err := <-finished:
		t.Fatalf("snapshot returned before its backup stopped: %v", err)
	default:
	}

	releaseBackup()
	testutil.RequireReceive(
		t, backupStopped, testutil.AsyncWait,
		"blob backup must stop after it is released",
	)
	err := testutil.RequireReceive(
		t, finished, testutil.AsyncWait,
		"snapshot must return after its backup stops",
	)
	require.ErrorIs(t, err, lifecycle.ErrCommitPauseExceeded)
	require.NoDirExists(t, dir)
}

func TestSnapshotBackupFailureCancelsPeerAndReleasesBarrier(t *testing.T) {
	t.Parallel()

	peerCancelled := make(chan struct{})
	releasePeer := make(chan struct{})
	setFailed := make(chan struct{})
	hooks := &backupHooks{
		blob: func(ctx context.Context, _ io.Writer) error {
			<-ctx.Done()
			close(peerCancelled)
			<-releasePeer
			return ctx.Err()
		},
		set: func(context.Context, io.Writer) error {
			close(setFailed)
			return errInjectedBackup
		},
	}
	db := newHookedDB(t, nil, hooks)
	dir := snapshotTestDir(t, "snap")
	result := make(chan error, 1)
	go func() {
		_, err := snapshotAt(
			t.Context(), db, dir,
			lifecycle.WithMaxCommitPause(10*time.Minute),
		)
		result <- err
	}()
	// The bound covers only the cancellation, measured from the failure: the
	// pause limit is far beyond it, so only the failed backup can cancel its
	// peer in time. Setup before the backups start is not timed.
	testutil.RequireReceive(
		t, setFailed, testutil.AsyncWait, "the set backup must run",
	)
	testutil.RequireReceive(
		t, peerCancelled, 5*time.Second,
		"a failed set backup must cancel the blob backup",
	)
	testutil.RequireNoReceive(
		t, result, 100*time.Millisecond,
		"the snapshot must not return while its cancelled peer still runs",
	)
	close(releasePeer)
	err := testutil.RequireReceive(
		t, result, testutil.AsyncWait, "the snapshot must return",
	)
	require.ErrorIs(t, err, errInjectedBackup)
	require.NoDirExists(t, dir)
	requireBarrierReleased(t, db)
}

func TestSnapshotCallerCancellationDoesNotPublishSuccessfulBackups(t *testing.T) {
	started := make(chan struct{}, 2)
	hooks := &backupHooks{
		blob: func(ctx context.Context, w io.Writer) error {
			started <- struct{}{}
			<-ctx.Done()
			_, err := io.WriteString(w, "blob")
			return err
		},
		set: func(ctx context.Context, w io.Writer) error {
			started <- struct{}{}
			<-ctx.Done()
			_, err := io.WriteString(w, "set")
			return err
		},
	}
	db := newHookedDB(t, nil, hooks)
	dir := snapshotTestDir(t, "snap")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := snapshotAt(ctx, db, dir)
		finished <- err
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("both snapshot backups did not start")
		}
	}
	cancel()
	select {
	case err := <-finished:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not return after cancellation")
	}
	require.NoDirExists(t, dir)
	requireBarrierReleased(t, db)
}

func TestSnapshotReturnsBothBackupFailures(t *testing.T) {
	t.Parallel()

	errBlobBackup := errors.New("injected blob backup failure")
	errMetadataBackup := errors.New("injected metadata backup failure")
	db := newHookedReleasedDB(t, nil, &backupHooks{
		blob: func(context.Context, io.Writer) error {
			return errBlobBackup
		},
		metadata: func(context.Context, string) error {
			return errMetadataBackup
		},
	})
	_, err := snapshotAt(t.Context(), db, snapshotTestDir(t, "snap"))
	require.ErrorIs(t, err, errBlobBackup)
	require.ErrorIs(t, err, errMetadataBackup)
}

func TestSnapshotWithoutMaxCommitPauseIsUnbounded(t *testing.T) {
	t.Parallel()

	hooks := &backupHooks{
		blob: func(ctx context.Context, w io.Writer) error {
			select {
			case <-time.After(200 * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			}
			_, err := w.Write([]byte("blob"))
			return err
		},
	}
	db := newHookedDB(t, nil, hooks)
	_, err := snapshotAt(t.Context(), db, snapshotTestDir(t, "snap"))
	require.NoError(t, err)
}

func TestSnapshotMaxCommitPauseExcludesBarrierWait(t *testing.T) {
	const (
		barrierWait = 10 * time.Minute
		backupHold  = time.Second
		maxPause    = 2 * time.Second
		waitTimeout = 5 * time.Second
	)
	reg := prometheus.NewRegistry()
	hooks := &backupHooks{
		set: func(_ context.Context, w io.Writer) error {
			_, err := io.WriteString(w, "set")
			return err
		},
	}
	db := newHookedDB(t, reg, hooks)
	dir := snapshotTestDir(t, "snapshot")
	synctest.Test(t, func(t *testing.T) {
		backupDeadline := make(chan time.Time, 1)
		hooks.blob = func(ctx context.Context, w io.Writer) error {
			deadline, _ := ctx.Deadline()
			backupDeadline <- deadline
			time.Sleep(backupHold)
			_, err := io.WriteString(w, "blob")
			return err
		}

		writer := database.NewTxn(t.Context(), db, true)
		defer writer.Release()
		result := make(chan error, 1)
		go func() {
			_, err := snapshotAt(
				t.Context(), db, dir, lifecycle.WithMaxCommitPause(maxPause),
			)
			result <- err
		}()

		// Keep the real commit barrier held past the whole pause budget.
		synctest.Wait()
		time.Sleep(barrierWait)
		synctest.Wait()
		require.Empty(t, result, "snapshot must wait on the held commit barrier")
		require.Empty(t, backupDeadline, "backups must wait for barrier acquisition")
		releasedAt := time.Now()
		require.NoError(t, writer.Rollback())

		require.Equal(t, releasedAt.Add(maxPause), testutil.RequireReceive(
			t, backupDeadline, waitTimeout, "snapshot backup deadline",
		))
		require.NoError(t, testutil.RequireReceive(
			t, result, waitTimeout, "snapshot completion",
		))
	})

	pause := gatherFamily(t, reg, "dingo_snapshot_commit_pause_seconds")
	require.NotNil(t, pause)
	for _, metric := range pause.GetMetric() {
		if metricLabel(metric, "result") == "ok" {
			require.Equal(t, uint64(1), metric.GetHistogram().GetSampleCount())
			require.Equal(t, backupHold.Seconds(), metric.GetHistogram().GetSampleSum())
			return
		}
	}
	t.Fatal("successful snapshot pause metric was not recorded")
}

func TestSnapshotRejectsNegativeMaxCommitPause(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	dir := snapshotTestDir(t, "snap")
	_, err := snapshotAt(
		t.Context(), db, dir, lifecycle.WithMaxCommitPause(-time.Second),
	)
	require.Error(t, err)
	require.NotErrorIs(t, err, lifecycle.ErrCommitPauseExceeded)
	require.NoDirExists(t, dir)
}

func TestSnapshotReleasesBarrierWhenBackupFails(t *testing.T) {
	t.Parallel()

	failBlob := func(context.Context, io.Writer) error {
		return errInjectedBackup
	}
	failSet := func(context.Context, io.Writer) error {
		return errInjectedBackup
	}
	failMetadata := func(context.Context, string) error {
		return errInjectedBackup
	}
	cases := []struct {
		name     string
		hooks    func() *backupHooks
		released bool
	}{
		{"blob", func() *backupHooks { return &backupHooks{blob: failBlob} }, false},
		{"set", func() *backupHooks { return &backupHooks{set: failSet} }, false},
		{"both", func() *backupHooks {
			return &backupHooks{blob: failBlob, set: failSet}
		}, false},
		{"metadata", func() *backupHooks {
			return &backupHooks{metadata: failMetadata}
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reg := prometheus.NewRegistry()
			open := newHookedDB
			if tc.released {
				open = newHookedReleasedDB
			}
			db := open(t, reg, tc.hooks())
			dir := snapshotTestDir(t, "snap")
			_, err := snapshotAt(t.Context(), db, dir)
			require.ErrorIs(t, err, errInjectedBackup)
			require.NoDirExists(t, dir)
			requireBarrierReleased(t, db)
			pause := gatherFamily(t, reg, "dingo_snapshot_commit_pause_seconds")
			require.NotNil(t, pause)
			results := map[string]uint64{}
			for _, mt := range pause.GetMetric() {
				results[metricLabel(mt, "result")] = mt.GetHistogram().GetSampleCount()
			}
			require.Equal(t, uint64(1), results["failed"])
		})
	}
}

func TestSnapshotReleasesBarrierOnCancellation(t *testing.T) {
	started := make(chan struct{}, 2)
	waitForCancellation := func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	hooks := &backupHooks{
		blob: func(ctx context.Context, _ io.Writer) error {
			return waitForCancellation(ctx)
		},
		set: func(ctx context.Context, _ io.Writer) error {
			return waitForCancellation(ctx)
		},
	}
	db := newHookedDB(t, nil, hooks)
	dir := snapshotTestDir(t, "snap")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := snapshotAt(ctx, db, dir)
		errCh <- err
	}()
	for range 2 {
		testutil.RequireReceive(
			t, started, 5*time.Second,
			"snapshot backups must start before cancellation",
		)
	}
	cancel()
	err := testutil.RequireReceive(
		t, errCh, 5*time.Second,
		"snapshot must return after cancellation",
	)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, lifecycle.ErrCommitPauseExceeded)
	require.NoDirExists(t, dir)
	requireBarrierReleased(t, db)
}

func TestSnapshotRecordsCommitPauseAndBytesMetrics(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	db := newHookedDB(t, reg, &backupHooks{})
	m, err := snapshotAt(t.Context(), db, snapshotTestDir(t, "snap"))
	require.NoError(t, err)

	pause := gatherFamily(t, reg, "dingo_snapshot_commit_pause_seconds")
	require.NotNil(t, pause, "pause histogram not registered")
	require.Len(t, pause.GetMetric(), 3)
	results := map[string]uint64{}
	for _, mt := range pause.GetMetric() {
		results[metricLabel(mt, "result")] = mt.GetHistogram().GetSampleCount()
	}
	require.Equal(t, map[string]uint64{"ok": 1, "failed": 0, "exceeded": 0}, results)

	written := gatherFamily(t, reg, "dingo_snapshot_bytes_written_total")
	require.NotNil(t, written, "bytes counter not registered")
	got := map[string]float64{}
	for _, mt := range written.GetMetric() {
		got[mt.GetLabel()[0].GetValue()] = mt.GetCounter().GetValue()
	}
	require.NotZero(t, m.UtxoSetBytes)
	require.Equal(t, map[string]float64{
		"blob":     float64(m.BlobBytes),
		"metadata": 0,
		"utxoset":  float64(m.UtxoSetBytes),
	}, got)
}

func TestSnapshotRecordsPauseResultOnFailure(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	hooks := &backupHooks{
		blob: func(ctx context.Context, _ io.Writer) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	db := newHookedDB(t, reg, hooks)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := snapshotAt(
		ctx, db, snapshotTestDir(t, "snap"),
		lifecycle.WithMaxCommitPause(20*time.Millisecond),
	)
	require.ErrorIs(t, err, lifecycle.ErrCommitPauseExceeded)

	pause := gatherFamily(t, reg, "dingo_snapshot_commit_pause_seconds")
	require.NotNil(t, pause)
	require.Len(t, pause.GetMetric(), 3)
	results := map[string]uint64{}
	for _, mt := range pause.GetMetric() {
		results[metricLabel(mt, "result")] = mt.GetHistogram().GetSampleCount()
	}
	require.Equal(t, uint64(1), results["exceeded"])
}

func TestSnapshotReusesMetricsForWrappedRegistry(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	wrapped := prometheus.WrapRegistererWith(prometheus.Labels{"network": "test"}, reg)
	db := newHookedDB(t, wrapped, &backupHooks{})
	for i := range 2 {
		dir := snapshotTestDir(t, fmt.Sprintf("snap-%d", i))
		_, err := snapshotAt(t.Context(), db, dir)
		require.NoError(t, err)
	}
	pause := gatherFamily(t, reg, "dingo_snapshot_commit_pause_seconds")
	require.NotNil(t, pause)
	var count uint64
	for _, mt := range pause.GetMetric() {
		if metricLabel(mt, "network") == "test" && metricLabel(mt, "result") == "ok" {
			count = mt.GetHistogram().GetSampleCount()
		}
	}
	require.Equal(t, uint64(2), count)
}

func TestSnapshotRejectsSuccessfulBackupAfterPauseDeadline(t *testing.T) {
	backupStarted := make(chan struct{}, 2)
	finishAfterDeadline := func(ctx context.Context) error {
		backupStarted <- struct{}{}
		<-ctx.Done()
		return nil
	}
	db := newHookedDB(t, nil, &backupHooks{
		blob: func(ctx context.Context, _ io.Writer) error {
			return finishAfterDeadline(ctx)
		},
		set: func(ctx context.Context, _ io.Writer) error {
			return finishAfterDeadline(ctx)
		},
	})
	dir := snapshotTestDir(t, "snapshot")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := snapshotAt(ctx, db, dir, lifecycle.WithMaxCommitPause(30*time.Millisecond))
		result <- err
	}()
	for range 2 {
		select {
		case <-backupStarted:
		case err := <-result:
			t.Fatalf("snapshot returned before both backups started: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("snapshot backups did not start")
		}
	}
	err := testutil.RequireReceive(
		t,
		result,
		5*time.Second,
		"snapshot must return after the pause deadline",
	)
	require.ErrorIs(t, err, lifecycle.ErrCommitPauseExceeded)
	require.NoDirExists(t, dir)
	requireBarrierReleased(t, db)
}

func TestSnapshotBoundsBlockedStateRead(t *testing.T) {
	hooks := &backupHooks{}
	db := newHookedDB(t, nil, hooks)
	dir := snapshotTestDir(t, "snapshot")
	synctest.Test(t, func(t *testing.T) {
		const maxPause = 30 * time.Millisecond
		release := make(chan struct{})
		started := make(chan struct{})
		finished := make(chan struct{})
		var releaseOnce sync.Once
		releaseRead := func() { releaseOnce.Do(func() { close(release) }) }
		defer releaseRead()
		hooks.stateRead = func() error {
			close(started)
			<-release
			close(finished)
			return nil
		}

		result := make(chan error, 1)
		go func() {
			_, err := snapshotAt(t.Context(), db, dir, lifecycle.WithMaxCommitPause(maxPause))
			result <- err
		}()
		testutil.RequireReceive(t, started, time.Second, "snapshot state reader")
		synctest.Wait()
		require.Empty(t, result, "snapshot returned before the state read deadline")

		err := testutil.RequireReceive(
			t, result, time.Second, "snapshot must bound the blocked state read",
		)
		require.ErrorIs(t, err, lifecycle.ErrCommitPauseExceeded)
		releaseRead()
		testutil.RequireReceive(t, finished, time.Second, "snapshot state reader exit")
		require.NoDirExists(t, dir)
		requireBarrierReleased(t, db)
	})
}
