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

package plugin

import "testing"

func TestZeroMetricsIsUsable(t *testing.T) {
	t.Parallel()
	var m Metrics
	m.Counter("unit_total", "Things.").Add(2)
	m.Gauge("unit_level", "Level.").Set(7)
	got := m.snapshot()
	if len(got) != 2 ||
		got[0].name != "unit_level" || got[0].value != 7 ||
		got[1].name != "unit_total" || got[1].value != 2 {
		t.Fatalf("unexpected snapshot: %+v", got)
	}
}
