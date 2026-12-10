//go:build unix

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

package leios

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestLocalVoteSafetyRejectsFIFOStateWithoutBlocking(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := NewFileLocalVoteSafety(dir, []byte("genesis"))
	require.NoError(t, err)
	key, err := ParseVoteSigningKey(
		"0000000000000000000000000000000000000000000000000000000000000001",
	)
	require.NoError(t, err)
	pub := key.PublicKeyBytes()
	identity := sha256.Sum256(append(slices.Clone(store.network), pub...))
	statePath := filepath.Join(dir, hex.EncodeToString(identity[:])+".state")
	require.NoError(t, syscall.Mkfifo(statePath, 0o600))
	result := make(chan error, 1)
	go func() {
		result <- store.Reserve(pub, 600, lcommon.NewBlake2b256([]byte("rb")))
	}()
	t.Cleanup(func() {
		// Unblock a reader stuck on the FIFO so the goroutine can exit.
		if w, err := os.OpenFile(
			statePath, os.O_WRONLY|syscall.O_NONBLOCK, 0,
		); err == nil {
			_ = w.Close()
		}
	})
	require.Error(t, testutil.RequireReceive(
		t, result, 5*time.Second, "reservation returns for a FIFO",
	))
}
