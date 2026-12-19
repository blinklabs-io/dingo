//go:build linux

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import "testing"

func TestDistributeLanesKeepsUnchainedOutputsOnTheFirstNode(t *testing.T) {
	t.Parallel()
	us := make([]utxo, 5)
	for i := range us {
		us[i] = utxo{index: uint32(i), value: 1}
	}
	lanes := distributeLanes(us, 4, false)
	if len(lanes) != 4 || len(lanes[0]) != 5 {
		t.Fatalf("unchained: want all 5 outputs on lane 0 of 4, got %v", lanes)
	}
	lanes = distributeLanes(us, 4, true)
	for i, want := range []int{2, 1, 1, 1} {
		if len(lanes[i]) != want {
			t.Fatalf("chained: lane %d holds %d outputs, want %d", i, len(lanes[i]), want)
		}
	}
}

func TestNodeEndpointDialsTheSocketOrTheGivenAddress(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		spec, name, network, address string
	}{
		{"pool1", "pool1", "unix", "/run/x/sock/pool1.socket"},
		{"pool2=192.0.2.7:6222", "pool2", "tcp", "192.0.2.7:6222"},
	} {
		name, conn := nodeEndpoint("/run/x", tc.spec, 42)
		if name != tc.name || conn.network != tc.network ||
			conn.address != tc.address || conn.magic != 42 {
			t.Errorf(
				"%s: got %s %s %s magic %d",
				tc.spec, name, conn.network, conn.address, conn.magic,
			)
		}
	}
}
