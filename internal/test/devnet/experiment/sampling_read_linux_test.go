//go:build linux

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

package experiment

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSamplingReadBudgetStartsAtItsRecordedBoundary(t *testing.T) {
	t.Parallel()

	start := time.Now().Add(-time.Hour)
	read, cancel := samplingReadContext(t.Context(), start, int64(time.Second))
	defer cancel()
	deadline, ok := read.Deadline()
	require.True(t, ok)
	require.True(t, deadline.Equal(start.Add(time.Second)))
	require.ErrorIs(t, read.Err(), context.DeadlineExceeded)
}

func TestSamplingReadBudgetUsesCapturedEndEvenBeforeTimerDispatch(
	t *testing.T,
) {
	t.Parallel()

	start := time.Unix(1, 0)
	require.NoError(
		t,
		samplingReadBudgetError(
			start,
			start.Add(time.Second),
			int64(time.Second),
		),
	)
	require.ErrorIs(
		t,
		samplingReadBudgetError(
			start,
			start.Add(time.Second+time.Nanosecond),
			int64(time.Second),
		),
		context.DeadlineExceeded,
	)
}
