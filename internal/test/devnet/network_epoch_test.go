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
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStablePointSelectionWaitsForTheDeclaredEpoch(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	old := ObservedHeader{
		Hash:        bytes.Repeat([]byte{1}, 32),
		Slot:        590,
		BlockNumber: 10,
	}
	current := ObservedHeader{
		Hash:        bytes.Repeat([]byte{2}, 32),
		Slot:        601,
		BlockNumber: 11,
	}
	selections, queries := 0, 0
	next := func(context.Context) (ObservedHeader, error) {
		selections++
		if selections < 3 {
			return old, nil
		}
		return current, nil
	}
	query := func(_ context.Context, h ObservedHeader) (map[string]uint64, error) {
		queries++
		epoch := uint64(0)
		if h.Slot >= 600 {
			epoch = 1
		}
		return map[string]uint64{"dingo": epoch, "reference": epoch}, nil
	}
	selected, err := awaitStableEpochPoint(
		ctx,
		1,
		map[string]uint64{"dingo": 0, "reference": 0},
		next,
		query,
	)
	require.NoError(t, err)
	require.Equal(t, current, selected)
	require.Equal(t, 2, queries)
	selected, err = awaitStableEpochPoint(
		ctx,
		0,
		nil,
		func(context.Context) (ObservedHeader, error) { return old, nil },
		func(context.Context, ObservedHeader) (map[string]uint64, error) {
			t.Fatal("ordinary trials must not query epoch selection")
			return nil, nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, old, selected)
}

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
