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

package dingo

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/internal/diskspace"
	"github.com/stretchr/testify/require"
)

func TestFullDiskShutsTheNodeDownWithAnError(t *testing.T) {
	t.Parallel()
	n := &Node{config: Config{
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}}
	n.ctx, n.cancel = context.WithCancel(t.Context())
	defer n.cancel()
	deps, err := n.storageDependencies(t.TempDir())
	require.NoError(t, err)
	require.NotNil(t, deps.OnDiskFull)

	deps.OnDiskFull(diskspace.ErrFull)

	require.ErrorIs(t, n.ctx.Err(), context.Canceled)
	require.ErrorIs(t, n.waitForShutdown(), diskspace.ErrFull)
}
