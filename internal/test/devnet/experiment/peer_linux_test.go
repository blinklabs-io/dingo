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
	"encoding/json"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPeerReadyAndFinalCountersBindDeclaredEvidence(t *testing.T) {
	t.Parallel()
	roles := map[string]PeerRole{
		"role": {
			ID:       "role",
			Kind:     "txpeer",
			Target:   "node",
			Endpoint: "127.0.0.1:5101",
		},
	}
	for name, body := range map[string]string{
		"valid_ready":      `{"kind":"ready","endpoint":"127.0.0.1:5101"}`,
		"wrong_ready":      `{"kind":"ready","endpoint":"127.0.0.1:5102"}`,
		"valid_zero":       `{"kind":"source_final","stats":{"produced":0,"delivered":0,"dropped":0,"discarded":0,"finalized":true}}`,
		"missing_counters": `{"kind":"source_final","stats":{"finalized":true}}`,
		"null_count":       `{"kind":"source_final","stats":{"produced":null,"delivered":0,"dropped":0,"discarded":0,"finalized":true}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var record PeerRecord
			require.NoError(t, json.Unmarshal([]byte(body), &record))
			record.Version = 1
			record.Run = "run"
			record.Experiment = "experiment"
			record.Role = "role"
			record.At = time.Now()
			p := ExternalPeer{
				plan:      PeerPlan{Run: "run", Experiment: "experiment"},
				ready:     map[string]string{},
				finals:    map[string]bool{},
				sequences: map[string]uint64{},
			}
			err := p.accept(record, roles)
			if name == "valid_ready" || name == "valid_zero" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// Finish must not read the reaper's exit time unless the process is reaped:
// Wait returns early when its context is cancelled, while the reaper is still
// writing it.
func TestPeerFinishWithCancelledContextDoesNotReadUnreapedExit(t *testing.T) {
	t.Parallel()
	read, write, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = read.Close() })
	child := &Process{
		cmd:         &exec.Cmd{},
		done:        make(chan struct{}),
		captureDone: make(chan struct{}),
	}
	reaped := make(chan struct{})
	release := make(chan struct{})
	go func() {
		defer close(reaped)
		<-release
		child.exitedAt = time.Now()
		close(child.done)
	}()
	peer := ExternalPeer{
		Process: child,
		plan: PeerPlan{
			DurationNS: int64(time.Millisecond),
			Roles:      []PeerRole{{ID: "role"}},
		},
		control:  write,
		prepared: true,
		final:    true,
		finals:   map[string]bool{"role": true},
		start:    time.Now().Add(-time.Hour),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	close(release)
	err = peer.Finish(ctx)
	<-reaped
	require.ErrorIs(t, err, context.Canceled)
}
