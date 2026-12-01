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
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMeasurementBoundariesPreserveTheDeclaredMonotonicWindow(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	j := NewJournal(&output)
	require.NoError(t, j.MeasureBoundary("start", j.start, time.Nanosecond))
	require.NoError(t, j.MeasureBoundary("end", j.start.Add(time.Nanosecond), time.Nanosecond))
	require.NoError(t, j.Finish(nil))
	var values []MeasurementBoundary
	require.NoError(t, ReadJournal(&output, func(row Record) error {
		var value MeasurementBoundary
		if err := json.Unmarshal(row.Data, &value); err != nil {
			return err
		}
		require.LessOrEqual(t, value.OccurredNS, row.ElapsedNS)
		require.Equal(t, value.OccurredNS-value.ScheduledNS, value.WakeLatenessNS)
		require.EqualValues(t, 1, value.DurationNS)
		values = append(values, value)
		return nil
	}))
	require.Len(t, values, 2)
	require.Zero(t, values[0].ScheduledNS)
	require.EqualValues(t, 1, values[1].ScheduledNS)
	require.Equal(t, j.start.UTC(), values[0].Scheduled)
	require.Equal(t, j.start.Add(time.Nanosecond).UTC(), values[1].Scheduled)
}

func TestMeasurementBoundariesRejectWallOnlyAndInvalidSchedules(t *testing.T) {
	t.Parallel()
	j := NewJournal(&bytes.Buffer{})
	require.ErrorContains(t, j.MeasureBoundary("start", j.start.UTC(), time.Second), "monotonic")
	require.ErrorContains(
		t,
		j.MeasureBoundary("start", j.start.Add(-time.Second), time.Second),
		"precedes",
	)
	require.ErrorContains(
		t,
		j.MeasureBoundary("end", time.Now().Add(time.Hour), time.Second),
		"has not occurred",
	)
	require.ErrorContains(t, j.MeasureBoundary("other", j.start, time.Second), "kind")
	require.ErrorContains(t, j.MeasureBoundary("start", j.start, 0), "duration")
}
