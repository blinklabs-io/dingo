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

// testCleanup is what testing.TB and rapid.T share of the cleanup a test
// ledger registers and of the failure that cleanup reports.
type testCleanup interface {
	Cleanup(func())
	Errorf(format string, args ...any)
}

// testOption sets one input of a test ledger before newTestLedgerState
// returns it.
type testOption func(*LedgerState)

// newTestLedgerState returns a ledger for a unit test that does not need
// NewLedgerState's database, chain manager and live UTxO set. It starts from
// the zero LedgerState and applies the options in order before the ledger is
// shared.
func newTestLedgerState(t testCleanup, opts ...testOption) *LedgerState {
	ls := &LedgerState{}

	for _, o := range opts {
		o(ls)
	}

	return ls
}
