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

//go:build unix

package devnetfaucet

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// silentNode accepts node-to-client connections and never answers, as a
// node that is wedged.
func silentNode(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "nf")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	listener, err := net.Listen("unix", path)
	require.NoError(t, err)
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		_ = listener.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	go func() {
		for {
			c, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	return path
}

func TestNodeBackendHonoursTheContextDeadline(t *testing.T) {
	t.Parallel()
	b := NewNodeBackend(silentNode(t))
	addr, err := common.NewAddressFromParts(
		common.AddressTypeKeyNone, 0, make([]byte, 28), nil,
	)
	require.NoError(t, err)
	calls := map[string]func(context.Context) error{
		"protocol parameters": func(ctx context.Context) error {
			_, err := b.ProtocolParameters(ctx)
			return err
		},
		"utxos": func(ctx context.Context) error {
			_, err := b.UTxOs(ctx, addr)
			return err
		},
		"output exists": func(ctx context.Context) error {
			_, err := b.OutputExists(ctx, [32]byte{}, 0)
			return err
		},
		"submit": func(ctx context.Context) error {
			return b.Submit(ctx, []byte{0x80})
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(
				t.Context(),
				100*time.Millisecond,
			)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- call(ctx) }()
			select {
			case err := <-done:
				require.Error(t, err)
				require.True(t, errors.Is(err, ErrNotReady), "%v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("the call outlived its context deadline")
			}
		})
	}
}
