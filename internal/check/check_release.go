//go:build !dingo_debug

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

import "context"

// Enabled reports whether the binary was built with the dingo_debug tag.
const Enabled = false

// Pre panics when a caller broke the contract of the method that calls it;
// in release builds it does nothing.
func Pre(_ bool, _ string) {}

// Post panics when the method that calls it broke its own contract; in
// release builds it does nothing.
func Post(_ bool, _ string) {}

// Slow runs fn, a read-only check, only in dingo_debug builds; in release
// builds fn is not called.
func Slow(_ func()) {}

// Held panics, in dingo_debug builds, when no goroutine holds l. It is a weak
// check: it proves that some goroutine holds the lock, not that the caller
// does, and on a sync.RWMutex it means a read or a write hold exists. In
// release builds it does nothing.
func Held(_ interface {
	TryLock() bool
	Unlock()
},
) {
}

// HeldTraced is Held for a lock whose TryLock takes a context. In release
// builds it does nothing.
func HeldTraced(_ interface {
	TryLock(ctx context.Context) bool
	Unlock()
},
) {
}
