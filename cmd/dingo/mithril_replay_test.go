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

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/stretchr/testify/require"
)

// TestMithrilReplayLedgerReleasesTheUtxoSetFirst pins that the bootstrap's
// live UTxO set is released before the replay, which opens the same directory.
// A release that fails stops the replay before it touches the database.
func TestMithrilReplayLedgerReleasesTheUtxoSetFirst(t *testing.T) {
	t.Parallel()

	failure := errors.New("close failed")
	replay := mithrilReplayLedger(
		&config.Config{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		func() error { return failure },
	)
	// A nil database would fail the replay, so a pass means it never started.
	err := replay(context.Background(), nil, t.TempDir(), nil)
	require.ErrorIs(t, err, failure)
}
