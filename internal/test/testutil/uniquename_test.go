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

package testutil

import (
	"regexp"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

var uniqueNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func TestUniqueNameIsUniqueUnderConcurrency(t *testing.T) {
	t.Parallel()
	const (
		workers   = 8
		perWorker = 20000
	)
	names := make([][]string, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			<-start
			out := make([]string, perWorker)
			for i := range out {
				out[i] = UniqueName("sqlstore")
			}
			names[w] = out
		})
	}
	close(start)
	wg.Wait()

	seen := make(map[string]struct{}, workers*perWorker)
	duplicates := 0
	for _, batch := range names {
		for _, name := range batch {
			if _, ok := seen[name]; ok {
				duplicates++
			}
			seen[name] = struct{}{}
		}
	}
	require.Zero(t, duplicates, "UniqueName returned a name more than once")
}

func TestUniqueNameIsValidUnquotedIdentifier(t *testing.T) {
	t.Parallel()
	name := UniqueName("sqlstore_genesis_stake")
	require.Regexp(t, uniqueNamePattern, name)
	require.LessOrEqual(t, len(name), 63)
	require.Greater(t, len(name), len("sqlstore_genesis_stake_"))
}

func TestUniqueNamePanicsWhenTooLong(t *testing.T) {
	t.Parallel()
	require.Panics(t, func() {
		UniqueName("a_very_long_prefix_that_cannot_fit_in_a_postgresql_identifier_limit")
	})
}
