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

package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

// scheduledJob names one periodic Store job and wires a counting callback
// into the Config fields that schedule it.
type scheduledJob struct {
	name string
	wire func(cfg *Config, every time.Duration, run func(context.Context) error)
}

var scheduledJobs = []scheduledJob{
	{
		name: "maintenance",
		wire: func(cfg *Config, every time.Duration, run func(context.Context) error) {
			cfg.Maintenance = run
			cfg.MaintenanceInterval = every
		},
	},
	{
		name: "vacuum",
		wire: func(cfg *Config, every time.Duration, run func(context.Context) error) {
			cfg.Vacuum = run
			cfg.VacuumInterval = every
		},
	},
}

func newScheduledStore(
	t *testing.T,
	job scheduledJob,
	every time.Duration,
	calls *atomic.Uint32,
) *Store {
	t.Helper()
	return newScheduledStoreWithLogger(t, job, every, func(context.Context) error {
		calls.Add(1)
		return nil
	}, nil)
}

func newScheduledStoreWithLogger(
	t *testing.T,
	job scheduledJob,
	every time.Duration,
	run func(context.Context) error,
	logger *slog.Logger,
) *Store {
	t.Helper()
	db, err := sql.Open(
		"sqlite",
		fmt.Sprintf(
			"file:sqlstore_%d?mode=memory&cache=shared",
			testStoreSequence.Add(1),
		),
	)
	require.NoError(t, err)
	cfg := Config{
		WriteDB:           db,
		Dialect:           SQLiteDialect(),
		Logger:            logger,
		LazyHotStatements: true,
	}
	job.wire(&cfg, every, run)
	store, err := New(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

// A job due while a ledger write holds a write-pool connection is postponed,
// not run: a full VACUUM or sweep on top of an active write path is what
// stalls block application.
func TestStorePostponesScheduledJobWhileWritePoolBusy(t *testing.T) {
	t.Parallel()
	for _, job := range scheduledJobs {
		t.Run(job.name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Uint32
			store := newScheduledStore(t, job, time.Millisecond, &calls)
			writer, err := store.writeDB.Conn(t.Context())
			require.NoError(t, err)
			defer writer.Close()
			require.NoError(t, store.Start(t.Context()))

			require.Never(
				t,
				func() bool { return calls.Load() > 0 },
				300*time.Millisecond,
				10*time.Millisecond,
				"%s ran while the write pool was busy",
				job.name,
			)
			require.NoError(t, writer.Close())
			require.Eventually(
				t,
				func() bool { return calls.Load() > 0 },
				10*time.Second,
				10*time.Millisecond,
				"%s did not run once the write pool was quiet",
				job.name,
			)
		})
	}
}

// Each actual job firing uses the configured interval plus a fresh jitter.
func TestStoreSchedulesJobsWithJitter(t *testing.T) {
	t.Parallel()
	const every = 24 * time.Hour
	for _, job := range scheduledJobs {
		t.Run(job.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ticks := make(chan time.Time, 1)
				store := newScheduledStoreWithLogger(t, job, every,
					func(ctx context.Context) error {
						select {
						case ticks <- time.Now():
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}, nil)
				last := time.Now()
				require.NoError(t, store.Start(t.Context()))
				seen := map[time.Duration]struct{}{}
				for range 4 {
					tick := testutil.RequireReceive(t, ticks, 2*every, "scheduled job")
					delay := tick.Sub(last)
					require.GreaterOrEqual(t, delay, every)
					require.LessOrEqual(t, delay, every+every/10)
					seen[delay] = struct{}{}
					last = tick
				}
				require.Greater(t, len(seen), 1, "successive intervals must vary")
			})
		})
	}
}

// A busy write pool postpones a day-long job and retries within the
// one-minute busy interval plus jitter.
func TestStoreRetriesPostponedJob(t *testing.T) {
	t.Parallel()
	const every = 24 * time.Hour
	const firstLatest = every + every/10
	const retryLatest = time.Minute + time.Minute/10
	for _, job := range scheduledJobs {
		t.Run(job.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Uint32
				store := newScheduledStore(t, job, every, &calls)
				writer, err := store.writeDB.Conn(t.Context())
				require.NoError(t, err)
				defer writer.Close()
				require.NoError(t, store.Start(t.Context()))

				time.Sleep(firstLatest)
				synctest.Wait()
				require.Zero(t, calls.Load(), "job ran with a writer checked out")
				require.NoError(t, writer.Close())
				time.Sleep(retryLatest)
				synctest.Wait()
				require.EqualValues(t, 1, calls.Load(), "the short retry did not run")
			})
		})
	}
}

func TestJitteredIntervalAtMaximumAcceptedDuration(t *testing.T) {
	t.Parallel()
	const maxAcceptedSeconds = uint64(9223372036)
	every := time.Duration(maxAcceptedSeconds) * time.Second
	for range 1000 {
		delay := jitteredInterval(every)
		require.Greater(t, delay, time.Duration(0))
		require.GreaterOrEqual(t, delay, every)
		require.LessOrEqual(t, delay, time.Duration(1<<63-1))
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A job that keeps coming due while the write pool is busy would otherwise
// never run and never say so.
func TestStoreWarnsWhenJobKeepsBeingPostponed(t *testing.T) {
	t.Parallel()
	const every = 24 * time.Hour
	const firstLatest = every + every/10
	const retryLatest = time.Minute + time.Minute/10
	const warnLatest = firstLatest + (postponeWarnEvery-1)*retryLatest
	for _, job := range scheduledJobs {
		t.Run(job.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var out lockedBuffer
				var calls atomic.Uint32
				store := newScheduledStoreWithLogger(t, job, every,
					func(context.Context) error {
						calls.Add(1)
						return nil
					},
					slog.New(slog.NewTextHandler(&out, nil)),
				)
				writer, err := store.writeDB.Conn(t.Context())
				require.NoError(t, err)
				defer writer.Close()
				require.NoError(t, store.Start(t.Context()))

				time.Sleep(every)
				synctest.Wait()
				require.NotContains(t, out.String(), "postponed while the write pool is busy")
				time.Sleep(warnLatest - every)
				synctest.Wait()
				require.Contains(t, out.String(), "postponed while the write pool is busy")
				require.Zero(t, calls.Load())
			})
		})
	}
}
