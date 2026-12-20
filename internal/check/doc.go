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

// Package check holds debug assertions for function contracts.
//
// Every function is active only in binaries built with the dingo_debug
// build tag; without it each is an empty function the compiler inlines away.
// Release builds therefore pay for evaluating the arguments and nothing else,
// which is why Pre and Post take an already computed bool: pass a comparison
// or two, never a call that iterates, allocates or reads the database. Put
// those in Slow, whose callback is not called in release builds:
//
//	check.Slow(func() { check.Pre(s.sorted(), "entries are sorted") })
//
// A failed check panics with the name of the function that made the call, so
// the report points at the component method whose contract broke.
//
//	func (s *Store) Publish(next State) {
//		check.Pre(next.Tip.BlockNumber >= s.floor, "tip below rollback floor")
//		// ...
//		check.Post(s.Load().Tip == next.Tip, "published tip is the tip asked for")
//	}
//
// Held asserts that a helper's caller holds the lock the helper relies on.
// It is weak by design: in debug builds it tries the lock, so it proves that
// some goroutine holds it, not which one. The intended acquisition site goes
// in a comment on the same line:
//
//	check.Held(&p.mu) // acquired in HandleHeader or Replay
//
// HeldTraced is the same check for a lock whose TryLock takes a context.
//
// Fatal ends the process, with status 2 and no unwinding, when a violation
// leaves the state too broken to continue. It writes the report and the
// goroutine stacks, up to 1 MiB of them, to stderr first. Use it only where a
// panic would let a recover swallow the violation or leave a lock held behind
// it.
//
// Checks never change the state they check: a slow check passed to Slow must
// be read-only, because release builds skip it. Held and HeldTraced take the
// lock for a moment when it is free, and release it before they panic.
package check
