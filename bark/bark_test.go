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

package bark

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// newTestBark builds a Bark wired to db, with no listening server (Start is
// never called), for exercising Acquire/PauseDB/ResumeDB directly.
func newTestBark(t *testing.T, db *database.Database) *Bark {
	t.Helper()
	b, err := NewBark(BarkConfig{DB: db, Port: 1})
	require.NoError(t, err)
	return b
}

func TestBarkListenAddrSupportsIPv6(t *testing.T) {
	t.Parallel()

	require.Equal(t, "[::1]:9091", barkListenAddr("::1", 9091))
	require.Equal(t, "127.0.0.1:9091", barkListenAddr("127.0.0.1", 9091))
}

func TestLifecycleMutexUnlockWithoutLockPanics(t *testing.T) {
	t.Parallel()

	var mutex lifecycleMutex
	panicValue := make(chan any, 1)
	go func() {
		defer func() { panicValue <- recover() }()
		mutex.Unlock()
	}()
	select {
	case got := <-panicValue:
		require.Equal(t, "unlock of unlocked lifecycleMutex", got)
	case <-time.After(time.Second):
		t.Fatal("Unlock blocked instead of panicking")
	}
}

// TestStartOnPortZeroBindsAFreePort asserts Port 0 asks the OS for a free port,
// which Addr then reports. Two servers started that way must not contend for
// one fixed port.
func TestStartOnPortZeroBindsAFreePort(t *testing.T) {
	t.Parallel()

	addrs := make(map[string]bool)
	for range 2 {
		b, err := NewBark(BarkConfig{DB: newTestDB(t), Host: "127.0.0.1"})
		require.NoError(t, err)
		require.NoError(t, b.Start(t.Context()))
		t.Cleanup(func() { _ = b.Stop(context.Background()) })
		_, port, err := net.SplitHostPort(b.Addr())
		require.NoError(t, err)
		require.NotEqual(t, "0", port)
		addrs[b.Addr()] = true
	}
	require.Len(t, addrs, 2)
}

func TestBarkServerTimeoutsSupportStreaming(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name   string
		useTLS bool
	}{
		{name: "cleartext"},
		{name: "TLS", useTLS: true},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			serverCtx, cancelServer := context.WithCancel(t.Context())
			cfg := BarkConfig{
				DB:   newTestDB(t),
				Host: "127.0.0.1",
			}
			if testCase.useTLS {
				cfg.TlsCertFilePath, cfg.TlsKeyFilePath = writeTestTLSCertKey(t)
			}

			b, err := NewBark(cfg)
			require.NoError(t, err)
			t.Cleanup(func() {
				cancelServer()
				require.Eventually(t, func() bool {
					return b.Addr() == ""
				}, 5*time.Second, 10*time.Millisecond,
					"Bark server must finish context-triggered shutdown")
				require.NoError(t, b.Stop(context.Background()))
			})
			require.NoError(t, b.Start(serverCtx))

			b.mu.Lock()
			server := b.server
			b.mu.Unlock()
			require.NotNil(t, server)
			require.Zero(t, server.WriteTimeout,
				"streaming responses must not have an overall write deadline")
			require.Zero(t, server.ReadHeaderTimeout)
			require.Zero(t, server.ReadTimeout)
			require.Zero(t, server.IdleTimeout)
		})
	}
}

// TestAcquireFailsFastWhilePaused guards against a real bug:
// a live Restore/Truncate closes the old *database.Database out from under
// any in-flight Bark request that's still holding a stale pointer to it —
// anywhere from a confusing internal error (sqlite) to an outright panic
// (Badger). PauseDB must make new Acquire calls fail immediately with
// ErrDBUnavailable, rather than either blocking (which would stall a
// request for the whole restore/truncate duration) or handing out a
// pointer that's about to be closed.
func TestAcquireFailsFastWhilePaused(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	b := newTestBark(t, db)

	paused := make(chan struct{})
	go func() {
		b.PauseDB()
		close(paused)
	}()
	testutil.RequireReceive(t, paused, time.Second, "PauseDB should complete "+
		"immediately when there is no in-flight Acquire holding the gate")

	_, release, err := b.Acquire()
	require.ErrorIs(t, err, ErrDBUnavailable)
	require.Nil(t, release)
}

// TestPauseDBWaitsForInFlightAcquire verifies PauseDB doesn't return — and
// therefore a caller closing the database it guards doesn't proceed — until
// every Acquire holder in flight when it was called has released.
//
// The wait is asserted through the gate's own state rather than through
// elapsed time. sync.RWMutex turns new readers away as soon as a writer is
// queued, so a PauseDB that is genuinely blocked behind the in-flight holder
// is observable: Acquire starts failing with ErrDBUnavailable, and cannot
// start failing for any other reason here. Asserting only that PauseDB had
// not returned after some interval would equally accept a PauseDB that never
// touched the gate at all and merely took a while — which is precisely the
// implementation that would let a live Restore/Truncate close the database
// under an in-flight Acquire holder.
func TestPauseDBWaitsForInFlightAcquire(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	b := newTestBark(t, db)

	_, release, err := b.Acquire()
	require.NoError(t, err)

	pauseDone := make(chan struct{})
	go func() {
		b.PauseDB()
		close(pauseDone)
	}()

	require.Eventually(t, func() bool {
		db, release, err := b.Acquire()
		if err == nil {
			require.NotNil(t, db)
			release()
			return false
		}
		return errors.Is(err, ErrDBUnavailable)
	}, 5*time.Second, time.Millisecond,
		"PauseDB must take the gate and turn new Acquire calls away while it "+
			"waits for the in-flight holder to release")

	// Holding a reader makes this deterministic rather than a race with a
	// timer: PauseDB cannot have completed while release is still unheld.
	select {
	case <-pauseDone:
		t.Fatal("PauseDB returned while an Acquire holder was still in flight")
	default:
	}

	release()
	testutil.RequireReceive(t, pauseDone, time.Second, "PauseDB should "+
		"complete promptly once the in-flight Acquire releases")
}

// TestResumeDBPublishesNewDBAndUnpauses verifies ResumeDB both republishes
// a (possibly different) *database.Database for future Acquire calls and
// releases the pause PauseDB put in place.
func TestResumeDBPublishesNewDBAndUnpauses(t *testing.T) {
	t.Parallel()

	oldDB := newTestDB(t)
	newDB := newTestDB(t)
	b := newTestBark(t, oldDB)

	b.PauseDB()
	_, _, err := b.Acquire()
	require.ErrorIs(t, err, ErrDBUnavailable)

	b.ResumeDB(newDB)

	got, release, err := b.Acquire()
	require.NoError(t, err)
	require.Same(t, newDB, got)
	release()
}

// TestAddrClearsAfterStop guards against a real bug: Stop
// (and the ctx-cancellation-triggered auto-shutdown goroutine Start
// starts) reset b.server to nil but left b.listenerAddr pointing at the
// now-closed listener's address, so Addr() kept returning that stale,
// no-longer-valid address after the server had actually stopped — instead
// of "", the same as before Start was ever called. A caller polling Addr()
// to tell "is bark actually listening right now" (or reusing it after a
// stop/restart cycle) could be misled into believing a dead address was
// still live.
func TestAddrClearsAfterStop(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	b, err := NewBark(
		BarkConfig{DB: db, Host: "127.0.0.1"},
	)
	require.NoError(t, err)
	require.Empty(t, b.Addr(), "Addr must be empty before Start is ever called")

	require.NoError(t, b.Start(context.Background()))
	require.NotEmpty(
		t,
		b.Addr(),
		"Addr must be populated once Start has bound the listener",
	)

	require.NoError(t, b.Stop(context.Background()))
	require.Empty(
		t,
		b.Addr(),
		"Addr must be cleared, not stale, once the server has stopped",
	)
}

// TestAddrClearsAfterStopTimesOut guards against a real bug: Stop
// only cleared b.server/b.listenerAddr in the branch where
// server.Shutdown returned nil, so a Stop call whose ctx deadline was hit
// before an active connection finished draining (Shutdown returns
// ctx.Err() in that case) left Addr() reporting the old listener address
// as if the server were still live. It isn't: http.Server.Shutdown closes
// every listener essentially immediately, before it even starts waiting
// on active connections to drain, so the listener is already gone
// regardless of whether Shutdown's wait times out or completes.
//
// To force that timeout path, this holds a connection open in a
// non-idle state (mid-request, so Shutdown's closeIdleConns can't reap
// it) and calls Stop with a deadline far shorter than that connection
// will ever take to finish. Whether the OS/runtime has actually
// finished accepting that connection and registered it as non-idle by
// the moment Stop runs is scheduling-dependent and not something this
// process can observe directly (no hook exists to poll it) -- so rather
// than pad a fixed guess with time.Sleep, this retries the whole
// dial-write-Stop sequence against a fresh listener/connection a bounded
// number of times until Stop actually reports the timeout it's supposed
// to, the same way a flaky-by-nature OS-timing assertion is made
// reliable by giving it several independent chances instead of one
// arbitrarily-padded one.
func TestAddrClearsAfterStopTimesOut(t *testing.T) {
	t.Parallel()

	const maxAttempts = 20
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		db := newTestDB(t)
		b, err := NewBark(
			BarkConfig{DB: db, Host: "127.0.0.1"},
		)
		require.NoError(t, err)
		require.NoError(t, b.Start(context.Background()))
		addr := b.Addr()
		require.NotEmpty(t, addr)

		// A raw connection that has sent a partial request line and
		// nothing more: the server has accepted it and is actively trying
		// to read the rest of the request (net/http.StateActive), so
		// Shutdown's closeIdleConns cannot close it out from under the
		// wait -- unlike a fully idle keep-alive connection, which
		// Shutdown reaps immediately regardless of ctx.
		conn, err := net.Dial("tcp", addr)
		require.NoError(t, err)
		_, err = conn.Write([]byte("GET / HTTP/1.1\r\n"))
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(
			context.Background(),
			20*time.Millisecond,
		)
		stopErr := b.Stop(ctx)
		cancel()
		_ = conn.Close()
		_ = db.Close()

		if stopErr == nil {
			// The connection wasn't registered as non-idle in time this
			// attempt (a scheduling artifact, not the behavior under
			// test) -- Stop succeeded normally, so Addr() being cleared
			// here would be true regardless of the fix. Retry with a
			// fresh server instead of asserting on an inconclusive run.
			continue
		}

		require.Empty(
			t, b.Addr(),
			"Addr must be cleared even when Stop's Shutdown call times "+
				"out, since the listener is already closed either way",
		)
		return
	}
	t.Fatalf(
		"Stop never reported a Shutdown timeout in %d attempts -- "+
			"could not exercise the timeout path this test guards",
		maxAttempts,
	)
}

// TestAddrClearsWhenStartContextIsCancelled is TestAddrClearsAfterStop's
// counterpart for the OTHER shutdown path: Start's own ctx being
// cancelled directly (not a separate call to Stop) triggers the same
// auto-shutdown goroutine, which must clear listenerAddr the same way.
func TestAddrClearsWhenStartContextIsCancelled(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	b, err := NewBark(
		BarkConfig{DB: db, Host: "127.0.0.1"},
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, b.Start(ctx))
	require.NotEmpty(t, b.Addr())

	cancel()
	testutil.WaitForCondition(t, func() bool {
		return b.Addr() == ""
	}, 5*time.Second, "Addr must clear once Start's ctx cancellation finishes shutting the server down")
}

// TestStopDoesNotDeadlockWithInFlightAcquire guards against a real
// deadlock: Stop holds b.mu for the entire duration of its blocking
// server.Shutdown call, which itself waits for in-flight requests to
// finish. If Acquire also needed b.mu to read config.DB (as it used to),
// a request whose handler calls Acquire — exactly the kind of in-flight
// request Shutdown is waiting to drain — could never make progress: Stop
// holds b.mu waiting for the handler to finish, while the handler's
// Acquire call blocks waiting for b.mu that Stop won't release until the
// handler finishes. Classic lock-ordering deadlock.
//
// This wires up a real http.Server (bypassing Start, which would use
// Bark's own gRPC handlers) with a handler that blocks until signaled,
// then calls Acquire. It uses b.mu.TryLock polling to deterministically
// wait until Stop has actually taken b.mu (and is therefore blocked
// inside Shutdown) before letting the handler proceed to call Acquire —
// otherwise the handler could race ahead and acquire first, never
// exercising the deadlock window at all. A bounded timeout on every wait
// makes a regression fail loudly instead of hanging the test suite.
func TestStopDoesNotDeadlockWithInFlightAcquire(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	b := newTestBark(t, db)

	entered := make(chan struct{})
	proceed := make(chan struct{})
	acquireDone := make(chan error, 1)

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-proceed
		_, release, err := b.Acquire()
		if release != nil {
			release()
		}
		acquireDone <- err
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := &http.Server{
		Handler: mux,
	} //nolint:gosec // test-only server, no real timeouts needed

	b.mu.Lock()
	b.server = server
	b.listenerAddr = ln.Addr()
	b.mu.Unlock()

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(ln)
	}()

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, getErr := testutil.NewHTTPClient(t).Get(
			"http://" + ln.Addr().String() + "/",
		) //nolint:noctx,gosec // test-only request to a loopback test server
		if getErr == nil {
			_ = resp.Body.Close()
		}
	}()

	testutil.RequireReceive(
		t, entered, 2*time.Second,
		"handler should have been entered by the in-flight request",
	)

	stopDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stopDone <- b.Stop(ctx)
	}()

	// Wait until b.mu is actually held (presumably by the Stop goroutine
	// above, blocked inside Shutdown waiting for our handler) before
	// letting the handler proceed to call Acquire. Stop holds b.mu for
	// its entire body, so once TryLock starts failing it stays failing
	// until Stop returns.
	testutil.WaitForCondition(t, func() bool {
		if b.mu.TryLock() {
			b.mu.Unlock()
			return false
		}
		return true
	}, 2*time.Second, "Stop should take b.mu before/while blocking in Shutdown")

	close(proceed)

	select {
	case err := <-acquireDone:
		require.NoError(
			t,
			err,
			"Acquire should succeed for the in-flight request",
		)
	case <-time.After(3 * time.Second):
		t.Fatal(
			"Acquire did not return -- deadlocked behind Stop's b.mu hold " +
				"while Stop's Shutdown waited for this very request to finish",
		)
	}

	select {
	case err := <-stopDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not return after the in-flight request completed")
	}

	testutil.RequireReceive(
		t,
		reqDone,
		2*time.Second,
		"client request should complete",
	)
	testutil.RequireReceive(
		t,
		serveDone,
		2*time.Second,
		"Serve should return once Shutdown completes",
	)
}

type listenerStartBarrier struct {
	slog.Handler
	first   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (h *listenerStartBarrier) Handle(ctx context.Context, rec slog.Record) error {
	if strings.HasPrefix(rec.Message, "starting bark gRPC ") &&
		h.first.CompareAndSwap(false, true) {
		close(h.entered)
		<-h.release
	}
	return h.Handler.Handle(ctx, rec)
}

// holdFirstPreflight parks the first Start at its listener announcement,
// while it holds the lifecycle lock and before preflight opens a socket.
func holdFirstPreflight(b *Bark) (entered <-chan struct{}, release func()) {
	barrier := &listenerStartBarrier{
		Handler: slog.NewTextHandler(io.Discard, nil),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	b.config.Logger = slog.New(barrier)
	return barrier.entered, sync.OnceFunc(func() { close(barrier.release) })
}

// goCall runs fn in a goroutine and returns its result channel plus a
// channel closed once it has finished.
func goCall(fn func() error) (result <-chan error, done <-chan struct{}) {
	res := make(chan error, 1)
	fin := make(chan struct{})
	go func() {
		res <- fn()
		close(fin)
	}()
	return res, fin
}

// settle waits for done, giving up after a short bound: a call correctly
// blocked behind Start never finishes, so the bound only has to be long
// enough for an unsynchronised implementation to get through.
func settle(done <-chan struct{}) {
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
	}
}

func TestStopDuringStartPreflightLeavesNoListener(t *testing.T) {
	t.Parallel()

	b, err := NewBark(BarkConfig{
		DB: newTestDB(t), Host: "127.0.0.1",
	})
	require.NoError(t, err)
	entered, release := holdFirstPreflight(b)
	defer release()

	startRes, _ := goCall(func() error { return b.Start(context.Background()) })
	testutil.RequireReceive(
		t,
		entered,
		5*time.Second,
		"Start never reached preflight",
	)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	timedStop, _ := goCall(func() error { return b.Stop(ctx) })
	require.ErrorIs(
		t,
		testutil.RequireReceive(
			t,
			timedStop,
			time.Second,
			"Stop ignored its deadline during preflight",
		),
		context.Canceled,
	)

	stopRes, stopDone := goCall(
		func() error { return b.Stop(context.Background()) },
	)
	settle(stopDone)
	release()

	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			startRes,
			5*time.Second,
			"Start did not return",
		),
	)
	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			stopRes,
			5*time.Second,
			"Stop did not return",
		),
	)
	// Stop is linearized after Start, so it must have closed the listener
	// Start bound.
	require.Empty(
		t,
		b.Addr(),
		"Stop must not leave a listener Start bound after it",
	)
}

func TestStartPreflightFailureDoesNotPublishServer(t *testing.T) {
	t.Parallel()

	certPath, _ := writeTestTLSCertKey(t)
	b, err := NewBark(BarkConfig{
		DB: newTestDB(t), Host: "127.0.0.1",
		TlsCertFilePath: certPath,
		TlsKeyFilePath:  filepath.Join(t.TempDir(), "missing.key"),
	})
	require.NoError(t, err)
	entered, release := holdFirstPreflight(b)
	defer release()

	firstRes, _ := goCall(func() error { return b.Start(context.Background()) })
	testutil.RequireReceive(
		t,
		entered,
		5*time.Second,
		"Start never reached preflight",
	)
	secondRes, _ := goCall(
		func() error { return b.Start(context.Background()) },
	)
	testutil.RequireNoReceive(t, secondRes, 200*time.Millisecond,
		"another Start must wait for the first preflight")
	release()

	for _, ch := range []<-chan error{firstRes, secondRes} {
		err := testutil.RequireReceive(
			t,
			ch,
			5*time.Second,
			"Start did not return",
		)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "already started",
			"a Start whose preflight fails must never have published a server")
		require.Contains(t, err.Error(), "TLS keypair")
	}
}

// TestResumeDBWithoutPauseDBDoesNotUnlockUnheldGate covers a ResumeDB that no
// PauseDB preceded, which would otherwise unlock an unlocked RWMutex and kill
// the process.
func TestResumeDBWithoutPauseDBDoesNotUnlockUnheldGate(t *testing.T) {
	t.Parallel()

	db := &database.Database{}
	b := newTestBark(t, db)

	b.ResumeDB(db)

	got, release, err := b.Acquire()
	require.NoError(t, err)
	require.Same(t, db, got)
	release()
}
