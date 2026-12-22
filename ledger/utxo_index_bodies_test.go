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
	"testing"

	"github.com/stretchr/testify/assert"
)

// Index bodies are kept once each, in the order they were first added.
func TestIndexBodiesKeepsFirstOccurrenceOrder(t *testing.T) {
	t.Parallel()
	b := newIndexBodies(0)
	for _, body := range []string{"b", "a", "b", "c", "a"} {
		b.add([]byte(body))
	}
	assert.Equal(
		t,
		[][]byte{[]byte("b"), []byte("a"), []byte("c")},
		b.bodies,
	)
}
