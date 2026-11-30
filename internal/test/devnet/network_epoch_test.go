//go:build linux && devnet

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

package devnet

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEpochCheckRequiresActualProgressAtEveryNode(t *testing.T) {
	t.Parallel()
	before := map[string]uint64{"dingo": 1, "reference": 1}
	require.NoError(
		t,
		verifyEpochTransitions(
			before,
			map[string]uint64{"dingo": 2, "reference": 2},
			1,
		),
	)
	require.Error(
		t,
		verifyEpochTransitions(
			before,
			map[string]uint64{"dingo": 1, "reference": 2},
			1,
		),
	)
	require.Error(
		t,
		verifyEpochTransitions(before, map[string]uint64{"dingo": 2}, 1),
	)
	require.Error(
		t,
		verifyEpochTransitions(
			before,
			map[string]uint64{"dingo": 0, "reference": 2},
			1,
		),
	)
	require.ErrorContains(
		t,
		verifyEpochTransitions(nil, map[string]uint64{"dingo": 2}, 1),
		"baseline",
	)
}
