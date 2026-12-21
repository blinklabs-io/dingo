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

package check_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/internal/check"
)

// recovered runs fn and returns the panic message, or "" when it did not
// panic.
func recovered(fn func()) (msg string) {
	defer func() {
		if r := recover(); r != nil {
			msg, _ = r.(string)
			if msg == "" {
				msg = "non-string panic"
			}
		}
	}()
	fn()
	return ""
}

func failingPre()  { check.Pre(false, "pre broke") }
func failingPost() { check.Post(false, "post broke") }

func TestPassingChecksNeverPanic(t *testing.T) {
	t.Parallel()
	check.Pre(true, "ok")
	check.Post(true, "ok")
	check.Slow(func() { check.Pre(true, "ok") })
	check.Slow(func() {})
}

func TestFailingChecks(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		fn   func()
		want string
	}{
		{"pre", failingPre, "failingPre: pre broke"},
		{"post", failingPost, "failingPost: post broke"},
		{
			"slow pre",
			func() { check.Slow(func() { check.Pre(false, "fn broke") }) },
			"fn broke",
		},
		{
			"slow",
			func() { check.Slow(func() { check.Post(false, "slow broke") }) },
			"slow broke",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := recovered(tc.fn)
			if check.Enabled {
				if !strings.Contains(got, tc.want) {
					t.Fatalf("panic %q does not contain %q", got, tc.want)
				}
				return
			}
			if got != "" {
				t.Fatalf("release build panicked: %q", got)
			}
		})
	}
}

// TestCallbacksOnlyRunInDebug proves release builds never call the callback
// of Slow, so a costly condition is not paid for.
func TestCallbacksOnlyRunInDebug(t *testing.T) {
	t.Parallel()
	var preCalls, slowCalls int
	check.Slow(func() { preCalls++; check.Pre(true, "counted") })
	check.Slow(func() { slowCalls++ })
	want := 0
	if check.Enabled {
		want = 1
	}
	if preCalls != want || slowCalls != want {
		t.Fatalf("callback calls = %d, %d; want %d", preCalls, slowCalls, want)
	}
}

func heldAsserter(l interface {
	TryLock() bool
	Unlock()
},
) {
	check.Held(l)
}

// TestHeld checks the weak lock-held assertion: it passes while any
// goroutine holds the lock, in either mode of an RWMutex, panics naming the
// asserting function when none does, and leaves the lock unlocked after
// that panic. Release builds never panic.
func TestHeld(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var rw sync.RWMutex
	wantPanic := func(name string, fn func()) {
		t.Helper()
		got := recovered(fn)
		if !check.Enabled {
			if got != "" {
				t.Fatalf("%s: release build panicked: %q", name, got)
			}
			return
		}
		if !strings.Contains(got, "heldAsserter: lock not held") {
			t.Fatalf("%s: panic %q does not name the asserter", name, got)
		}
	}
	wantPass := func(name string, fn func()) {
		t.Helper()
		if got := recovered(fn); got != "" {
			t.Fatalf("%s: panicked: %q", name, got)
		}
	}

	wantPanic("unlocked mutex", func() { heldAsserter(&mu) })
	if !mu.TryLock() {
		t.Fatal("Held left the mutex locked")
	}
	wantPass("locked mutex", func() { heldAsserter(&mu) })
	// Weak by design: a hold taken on another goroutine also satisfies it.
	mu.Unlock()
	locked := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		mu.Lock()
		close(locked)
		<-release
		mu.Unlock()
	}()
	<-locked
	wantPass("mutex held by another goroutine", func() { heldAsserter(&mu) })
	close(release)
	<-done

	wantPanic("unlocked rwmutex", func() { heldAsserter(&rw) })
	rw.RLock()
	wantPass("read-held rwmutex", func() { heldAsserter(&rw) })
	rw.RUnlock()
	rw.Lock()
	wantPass("write-held rwmutex", func() { heldAsserter(&rw) })
	rw.Unlock()
	if !rw.TryLock() {
		t.Fatal("Held left the rwmutex locked")
	}
	rw.Unlock()
}

// tracedLock is a lock whose TryLock takes a context. It records the context
// its last TryLock was given.
type tracedLock struct {
	// mu is the lock itself.
	mu sync.Mutex
	// tried is the context of the last TryLock call.
	tried context.Context
}

// TryLock tries mu and records ctx.
func (l *tracedLock) TryLock(ctx context.Context) bool {
	l.tried = ctx
	return l.mu.TryLock()
}

// Unlock releases mu.
func (l *tracedLock) Unlock() {
	l.mu.Unlock()
}

func heldTracedAsserter(l interface {
	TryLock(context.Context) bool
	Unlock()
},
) {
	check.HeldTraced(l)
}

// TestHeldTraced checks the weak lock-held assertion for a lock whose
// TryLock takes a context: it passes while the lock is held, panics naming
// the asserting function when it is free, leaves the lock unlocked after that
// panic, and probes with a context that carries no task. Release builds never
// panic.
func TestHeldTraced(t *testing.T) {
	t.Parallel()

	var l tracedLock

	got := recovered(func() { heldTracedAsserter(&l) })
	if !check.Enabled {
		if got != "" {
			t.Fatalf("release build panicked: %q", got)
		}

		return
	}

	if !strings.Contains(got, "heldTracedAsserter: lock not held") {
		t.Fatalf("panic %q does not name the asserter", got)
	}

	if l.tried != context.Background() {
		t.Fatalf("TryLock got context %v, want context.Background()", l.tried)
	}

	if !l.mu.TryLock() {
		t.Fatal("HeldTraced left the lock locked")
	}

	if got := recovered(func() { heldTracedAsserter(&l) }); got != "" {
		t.Fatalf("held lock: panicked: %q", got)
	}

	l.mu.Unlock()
}
