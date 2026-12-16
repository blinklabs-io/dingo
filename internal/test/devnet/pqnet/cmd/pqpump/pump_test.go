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
