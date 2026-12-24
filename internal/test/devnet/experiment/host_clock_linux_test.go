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
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHostClockCapturesRealKernelBoundsAndProcessTimeNamespace(
	t *testing.T,
) {
	t.Parallel()
	first, second := ReadHostClockPair(), ReadHostClockPair()
	require.Empty(t, first.Error)
	require.Empty(t, second.Error)
	low, high, err := first.OffsetBounds()
	require.NoError(t, err)
	require.LessOrEqual(t, low, high)
	require.GreaterOrEqual(t, second.BeforeNS, first.AfterNS)
	identity, err := InspectProcess(os.Getpid())
	require.NoError(t, err)
	process := &Process{Identity: identity}
	require.NoError(t, process.Alive())
	process.Identity.TimeNamespace = "different-time-namespace"
	require.ErrorContains(t, process.Alive(), "time namespace changed")
}

func TestHostClockCannotAttestAnotherProcessAsItsCollector(t *testing.T) {
	t.Parallel()
	identity, err := InspectProcess(os.Getppid())
	require.NoError(t, err)
	process := &Process{
		Spec:     ProcessSpec{Name: "benchmark-collector", Generation: 1},
		Identity: identity,
	}
	require.NoError(t, process.Alive())
	require.ErrorContains(
		t,
		process.RecordHostClock("start", NewJournal(io.Discard)),
		"calling collector",
	)
}
