//go:build dingo_debug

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

package check

import (
	"context"
	"fmt"
	"runtime"
)

// Enabled reports whether the binary was built with the dingo_debug tag.
const Enabled = true

// Pre panics when a caller broke the contract of the method that calls it.
// ok is evaluated in every build, so pass a comparison, not a computation.
func Pre(ok bool, what string) {
	if !ok {
		fail("precondition", what)
	}
}

// Post panics when the method that calls it broke its own contract.
// ok is evaluated in every build, so pass a comparison, not a computation.
func Post(ok bool, what string) {
	if !ok {
		fail("postcondition", what)
	}
}

// Slow runs fn, a check that iterates, allocates or reads the database,
// only in dingo_debug builds. fn must not change state and reports a
// violation by calling Pre or Post.
func Slow(fn func()) {
	fn()
}

// Held panics when no goroutine holds l: it tries l.TryLock and, if that
// succeeds, unlocks again and panics. It is a weak check. It proves that some
// goroutine holds the lock, not that the caller does, and on a sync.RWMutex a
// failed TryLock means a read or a write hold exists. Use it in a helper that
// relies on its caller's lock, with the intended acquisition site in a
// comment on the same line.
func Held(l interface {
	TryLock() bool
	Unlock()
},
) {
	if l.TryLock() {
		l.Unlock()
		fail("lock check", "lock not held")
	}
}

// HeldTraced is Held for a lock whose TryLock takes a context. It probes with
// context.Background(),
// so the probe's hold region, which ends on the next line, belongs to no
// task. It is as weak as Held.
func HeldTraced(l interface {
	TryLock(ctx context.Context) bool
	Unlock()
},
) {
	if l.TryLock(context.Background()) {
		l.Unlock()
		fail("lock check", "lock not held")
	}
}

// fail panics naming the function two frames up: the one that called Pre,
// Post, Held or HeldTraced.
func fail(kind, what string) {
	name := "unknown"
	if pc, _, _, ok := runtime.Caller(2); ok {
		if f := runtime.FuncForPC(pc); f != nil {
			name = f.Name()
		}
	}
	panic(fmt.Sprintf("check: %s failed in %s: %s", kind, name, what))
}
